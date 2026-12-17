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

  import Ecto.Query

  alias Beam.{Auth, Events, Redactor, Repo, Scheduler}
  alias Beam.Auth.Operator
  alias Beam.Connectors.Source
  alias Beam.Connectors.Source.FetchResult
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Policy.PolicyDecision

  alias Beam.Schemas.{
    ArtifactRecord,
    ExternalAction,
    PendingDecision,
    Project,
    Run,
    Task,
    Validations
  }

  @default_ttl_sec 300
  @min_ttl_sec 30
  @max_ttl_sec 900
  @default_fixture_max_bytes 1_048_576
  @fixture_retention_days 30

  @supported_actions [:fetch_once, :approve_once, :deny]
  @approve_once_kinds ~w(
    scope_expansion
    effort_mismatch_fallback
    budget_increase
    human_critical_review
    git_publish_pr
  )

  # ---------------------------------------------------------------------------
  # Query API
  # ---------------------------------------------------------------------------

  @doc """
  Fetches a single `%PendingDecision{}` by ID, returning `nil` if not found.
  """
  @spec get_decision(String.t(), keyword()) :: PendingDecision.t() | nil
  def get_decision(id, opts \\ []) when is_binary(id) do
    repo = Keyword.get(opts, :repo, Repo)
    preload = Keyword.get(opts, :preload, [])

    case repo.get(PendingDecision, id) do
      nil -> nil
      decision when preload == [] -> decision
      decision -> repo.preload(decision, preload)
    end
  end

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
  def list_decisions(run_id_or_all \\ :all, opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)

    query =
      PendingDecision
      |> maybe_filter_run(run_id_or_all)
      |> maybe_filter_status(Keyword.get(opts, :status))
      |> maybe_filter_field(:policy_outcome, Keyword.get(opts, :policy_outcome))
      |> maybe_filter_field(:decision_kind, Keyword.get(opts, :decision_kind))
      |> maybe_filter_field(:task_id, Keyword.get(opts, :task_id))
      |> order_by([d], desc: d.inserted_at, desc: d.id)
      |> maybe_limit(Keyword.get(opts, :limit))

    repo.all(query)
  end

  @doc """
  Lists currently pending decisions (ordered soonest-expiring first).
  Pass `run_id: run_id` in `opts` to scope to a single run.
  """
  @spec list_pending(keyword()) :: [PendingDecision.t()]
  def list_pending(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)

    PendingDecision
    |> maybe_filter_run(Keyword.get(opts, :run_id, :all))
    |> where([d], d.status == "pending")
    |> order_by([d], asc: d.expires_at, asc: d.inserted_at)
    |> maybe_limit(Keyword.get(opts, :limit))
    |> repo.all()
  end

  # ---------------------------------------------------------------------------
  # Creating Pending Approval Requests & Non-Overridable Blocked Records
  # ---------------------------------------------------------------------------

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
  def create_request(attrs, opts \\ []) when is_map(attrs) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    run_id = fetch_str(attrs, :run_id)
    task_id = fetch_str(attrs, :task_id)
    attempt_id = fetch_str(attrs, :attempt_id)

    if is_nil(run_id) do
      {:error, :missing_run_id}
    else
      with {:ok, run, project, task} <- load_context(repo, run_id, task_id) do
        decision_kind = resolve_decision_kind(attrs)

        if decision_kind == "test_access_fetch" do
          create_test_access_request(repo, run, project, task, attempt_id, attrs, opts, now_utc, broadcast?)
        else
          create_general_request(
            repo,
            run,
            project,
            task,
            attempt_id,
            decision_kind,
            attrs,
            opts,
            now_utc,
            broadcast?
          )
        end
      end
    end
  end

  @doc """
  Persists a non-overridable policy block (`policy_outcome: "blocked"`,
  `status: "blocked_no_override"`) with policy rule, explanation, and concrete
  remediation; moves any dependent task (`task_id != nil`) to `'blocked'` and
  broadcasts post-commit on `"run:\#{run_id}"` and `"approvals:pending"`.
  """
  @spec create_blocked_record(map(), keyword()) ::
          {:ok, PendingDecision.t()} | {:error, term()}
  def create_blocked_record(attrs, opts \\ []) when is_map(attrs) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    run_id = fetch_str(attrs, :run_id)
    task_id = fetch_str(attrs, :task_id)
    attempt_id = fetch_str(attrs, :attempt_id)

    if is_nil(run_id) do
      {:error, :missing_run_id}
    else
      with {:ok, run, project, task} <- load_context(repo, run_id, task_id) do
        policy_decision = fetch_any(attrs, :policy_decision)
        persist_blocked_decision(repo, run, project, task, attempt_id, attrs, policy_decision, now_utc, opts, broadcast?)
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Atomic Single-Use Decision Consumption (§3.4(c))
  # ---------------------------------------------------------------------------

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
  def decide(actor_or_run_id, decision_id, action, params \\ %{}, opts_or_actor \\ [])

  def decide(run_id, decision_id, action, params, %Operator{} = actor)
      when is_binary(run_id) and is_binary(decision_id) do
    merged_params = Map.put(params || %{}, :run_id, run_id)
    decide(actor, decision_id, action, merged_params, [])
  end

  def decide(actor, decision_id, action, params, opts)
      when is_binary(decision_id) and is_list(opts) do
    params = if is_map(params), do: params, else: %{}
    normalized_action = normalize_action(action)
    auth_action = if is_atom(normalized_action), do: normalized_action, else: :invalid_decision_action

    # Re-verify operator authorization against live operator.token BEFORE any DB mutation
    Auth.authorize!(actor, auth_action, {:decision, decision_id})

    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    tx_result =
      run_in_immediate_tx(repo, fn ->
        do_decide_tx(repo, actor, decision_id, normalized_action, action, params, now_utc, opts)
      end)

    case tx_result do
      {:ok, {:replayed_ok, cached}} ->
        {:ok, Map.put(cached, :replayed, true)}

      {:ok, {:replayed_error, reason}} ->
        {:error, reason}

      {:ok, {:rejected, reason, events}} ->
        if broadcast? and events != [], do: Events.broadcast_after_commit(events)
        {:error, reason}

      {:ok, {:fetch_once_approved, decision, ext_action, event}} ->
        if broadcast?, do: Events.broadcast_after_commit(event)
        handle_post_commit_fetch(decision, ext_action, event, repo, opts)

      {:ok, {:decided, decision, event, kick_scheduler?}} ->
        if broadcast?, do: Events.broadcast_after_commit(event)
        if kick_scheduler?, do: safe_kick_scheduler(decision.run_id, repo, opts)
        {:ok, %{decision: decision, event: event, replayed: false}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Approved Connector Fetch Execution (Outside DB Transaction)
  # ---------------------------------------------------------------------------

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
  def execute_approved_fetch(decision_id, opts \\ []) when is_binary(decision_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    prepare_result =
      run_in_immediate_tx(repo, fn ->
        prepare_fetch_in_flight(repo, decision_id, now_utc)
      end)

    case prepare_result do
      {:ok, {:already_succeeded, decision, ext_action, artifact}} ->
        {:ok,
         %{
           decision: decision,
           external_action: ext_action,
           artifact: artifact,
           already_succeeded: true
         }}

      {:ok, {:ready_to_fetch, decision, ext_action}} ->
        run_connector_fetch_and_finalize(repo, decision, ext_action, opts, broadcast?)

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Atomically finalizes a connector fetch (or crash-recovered durable receipt)
  in SQLite: inserts `artifact_records`, marks `external_actions` `'succeeded'`,
  attaches the read-only fixture to `tasks.input_refs_json`, transitions the
  task from `'awaiting_approval'` to `'ready'`, and appends a `run_events` entry.

  Called by both `execute_approved_fetch/2` and `Beam.Recovery.Reconciler`.
  """
  @spec finalize_reconciled_fetch(String.t(), FetchResult.t(), keyword()) ::
          {:ok, map()} | {:error, term()}
  def finalize_reconciled_fetch(external_action_id, %FetchResult{} = fetch_result, opts \\ [])
      when is_binary(external_action_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    reconciled? = Keyword.get(opts, :reconciled, true)

    tx_result =
      run_in_immediate_tx(repo, fn ->
        case repo.get(ExternalAction, external_action_id) do
          nil ->
            {:error, :external_action_not_found}

          %ExternalAction{status: "succeeded"} = already ->
            artifact = if already.stored_artifact_id, do: repo.get(ArtifactRecord, already.stored_artifact_id), else: nil
            {:ok, {:already_finalized, already, artifact}}

          %ExternalAction{} = ext_action ->
            decision = repo.get!(PendingDecision, ext_action.pending_decision_id)
            finalize_connector_fetch_tx(repo, ext_action, decision, fetch_result, now_utc, reconciled?)
        end
      end)

    case tx_result do
      {:ok, {:already_finalized, ext_action, artifact}} ->
        {:ok,
         %{
           external_action: ext_action,
           artifact: artifact,
           fetch_result: fetch_result,
           already_finalized: true
         }}

      {:ok, %{event: event} = result} ->
        if broadcast? and event, do: Events.broadcast_after_commit(event)
        safe_kick_scheduler(result.external_action.run_id, repo, opts)
        {:ok, result}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Expiry & Drift Invalidation Sweeps
  # ---------------------------------------------------------------------------

  @doc """
  Marks all `'pending'` decisions whose `expires_at <= now_utc` as `'expired'`,
  moves any dependent `'awaiting_approval'` tasks to `'blocked'` / `'unverified'`
  (leaving independent tasks undisturbed), emits `decision_expired` events, and
  broadcasts post-commit.
  """
  @spec expire_stale_decisions(keyword()) ::
          {:ok, %{expired_ids: [String.t()], count: non_neg_integer(), events: list()}}
          | {:error, term()}
  def expire_stale_decisions(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    run_id = Keyword.get(opts, :run_id)

    tx_result =
      run_in_immediate_tx(repo, fn ->
        stale =
          PendingDecision
          |> maybe_filter_run(run_id || :all)
          |> where([d], d.status == "pending" and d.expires_at <= ^now_utc)
          |> order_by([d], asc: d.expires_at, asc: d.id)
          |> repo.all()

        now_iso = Validations.iso8601_usec(now_utc)

        {expired_ids, events} =
          Enum.reduce(stale, {[], []}, fn decision, {ids_acc, ev_acc} ->
            %{num_rows: changed} =
              repo.query!(
                """
                UPDATE pending_decisions
                SET status = 'expired',
                    updated_at = ?1
                WHERE id = ?2 AND status = 'pending'
                """,
                [now_iso, decision.id]
              )

            if changed == 1 do
              if decision.task_id do
                repo.query!(
                  """
                  UPDATE tasks
                  SET status = 'blocked',
                      finding_status = 'unverified',
                      updated_at = ?1
                  WHERE id = ?2 AND status = 'awaiting_approval'
                  """,
                  [now_iso, decision.task_id]
                )
              end

              event =
                Events.append_event!(
                  decision.run_id,
                  %{
                    event_type: "decision_expired",
                    entity_type: "pending_decision",
                    entity_id: decision.id,
                    actor: "system",
                    occurred_at: now_utc,
                    payload: %{
                      decision_id: decision.id,
                      decision_kind: decision.decision_kind,
                      task_id: decision.task_id,
                      expires_at: Validations.iso8601_usec(decision.expires_at)
                    }
                  },
                  repo: repo
                )

              {[decision.id | ids_acc], [event | ev_acc]}
            else
              {ids_acc, ev_acc}
            end
          end)

        {:ok, %{expired_ids: Enum.reverse(expired_ids), count: length(expired_ids), events: Enum.reverse(events)}}
      end)

    case tx_result do
      {:ok, %{events: events} = result} ->
        if broadcast? and events != [] and not repo.in_transaction?() do
          Events.broadcast_after_commit(events)
        end

        {:ok, result}

      {:error, reason} ->
        {:error, reason}
    end
  end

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
  def invalidate_for_drift(run_id, reason, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    actor = Keyword.get(opts, :actor, "system") |> to_string()
    reason_str = to_string(reason)

    tx_result =
      run_in_immediate_tx(repo, fn ->
        query =
          PendingDecision
          |> where([d], d.run_id == ^run_id and d.status == "pending")
          |> maybe_filter_field(:task_id, Keyword.get(opts, :task_id))
          |> maybe_filter_candidate_not(Keyword.get(opts, :candidate_commit_sha_not))
          |> maybe_filter_policy_lt(Keyword.get(opts, :policy_version_lt))
          |> order_by([d], asc: d.inserted_at, asc: d.id)

        decisions = repo.all(query)
        now_iso = Validations.iso8601_usec(now_utc)

        {invalidated_ids, events} =
          Enum.reduce(decisions, {[], []}, fn decision, {ids_acc, ev_acc} ->
            %{num_rows: changed} =
              repo.query!(
                """
                UPDATE pending_decisions
                SET status = 'invalidated',
                    updated_at = ?1
                WHERE id = ?2 AND status = 'pending'
                """,
                [now_iso, decision.id]
              )

            if changed == 1 do
              event =
                Events.append_event!(
                  run_id,
                  %{
                    event_type: "decision_invalidated",
                    entity_type: "pending_decision",
                    entity_id: decision.id,
                    actor: actor,
                    occurred_at: now_utc,
                    payload: %{
                      decision_id: decision.id,
                      decision_kind: decision.decision_kind,
                      task_id: decision.task_id,
                      reason: reason_str
                    }
                  },
                  repo: repo
                )

              {[decision.id | ids_acc], [event | ev_acc]}
            else
              {ids_acc, ev_acc}
            end
          end)

        {:ok,
         %{
           invalidated_ids: Enum.reverse(invalidated_ids),
           count: length(invalidated_ids),
           events: Enum.reverse(events)
         }}
      end)

    case tx_result do
      {:ok, %{events: events} = result} ->
        if broadcast? and events != [] and not repo.in_transaction?() do
          Events.broadcast_after_commit(events)
        end

        {:ok, result}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Request Creation Internals
  # ---------------------------------------------------------------------------

  defp create_test_access_request(repo, run, project, task, attempt_id, attrs, opts, now_utc, broadcast?) do
    active_sha = active_commit_sha(run)
    inputs_digest = current_inputs_digest(run, task)
    check_name = fetch_str(attrs, :check_name) || (task && task.check_name)
    raw_resource = fetch_any(attrs, :resource) || fetch_any(attrs, :external_resource)
    agent_rationale = sanitize_agent_rationale(fetch_str(attrs, :agent_rationale) || fetch_str(attrs, :purpose))

    policy_request =
      attrs
      |> Map.put(:run_id, run.id)
      |> Map.put(:task_id, task && task.id)
      |> Map.put(:attempt_id, attempt_id)
      |> Map.put(:check_name, check_name)
      |> Map.put(:base_commit_sha, run.base_commit_sha)
      |> Map.put(:candidate_commit_sha, active_sha)
      |> Map.put(:inputs_digest, inputs_digest)
      |> Map.put(:policy_version, project.policy_version)
      |> Map.put(:agent_rationale, agent_rationale)
      |> maybe_put_resource(raw_resource)

    policy_ctx = %{
      project: project,
      run_id: run.id,
      task_id: task && task.id,
      attempt_id: attempt_id,
      base_commit_sha: run.base_commit_sha,
      candidate_commit_sha: active_sha,
      environment_digest: run.environment_digest,
      policy_version: project.policy_version,
      now: now_utc,
      runner_capabilities: Keyword.get(opts, :runner_capabilities),
      runner_opts: Keyword.get(opts, :runner_opts, []),
      connector_opts: Keyword.get(opts, :connector_opts, [])
    }

    case Policy.evaluate(policy_request, policy_ctx) do
      {:blocked, %PolicyDecision{} = pd} ->
        case persist_blocked_decision(repo, run, project, task, attempt_id, attrs, pd, now_utc, opts, broadcast?) do
          {:ok, blocked_decision} -> {:blocked, blocked_decision}
          {:error, reason} -> {:error, reason}
        end

      {:automatic, %PolicyDecision{} = pd} ->
        {:automatic, pd}

      {:approval_needed, %PolicyDecision{} = pd} ->
        expires_at = normalize_usec(pd.expires_at)

        binding_digest =
          Policy.compute_request_binding_digest(%{
            run_id: run.id,
            task_id: task && task.id,
            attempt_id: attempt_id,
            check_name: pd.check_name,
            base_commit_sha: run.base_commit_sha,
            candidate_commit_sha: active_sha,
            target_revision_sha: pd.target_revision_sha,
            inputs_digest: inputs_digest,
            policy_version: project.policy_version,
            runner_profile: pd.profile,
            action_type: pd.action_type || "read_file",
            resource_canonical: pd.resource_canonical
          })

        decision_attrs = %{
          run_id: run.id,
          task_id: task && task.id,
          attempt_id: attempt_id,
          decision_kind: "test_access_fetch",
          policy_outcome: "approval_needed",
          check_name: pd.check_name,
          runner_profile: pd.profile,
          policy_version: project.policy_version,
          base_commit_sha: run.base_commit_sha,
          candidate_commit_sha: active_sha,
          target_revision_sha: pd.target_revision_sha,
          inputs_digest: inputs_digest,
          request_binding_digest: binding_digest,
          action_type: pd.action_type || "read_file",
          resource_canonical: pd.resource_canonical || %{},
          exact_operation: pd.exact_operation,
          what_leaves_machine: pd.what_leaves_machine,
          what_test_receives: pd.what_test_receives,
          agent_rationale: agent_rationale,
          blocker_remediation: pd.remediation,
          status: "pending",
          expires_at: expires_at
        }

        persist_pending_decision(repo, run, task, attempt_id, decision_attrs, now_utc, opts, broadcast?)
    end
  end

  defp create_general_request(
         repo,
         run,
         project,
         task,
         attempt_id,
         decision_kind,
         attrs,
         opts,
         now_utc,
         broadcast?
       ) do
    active_sha = active_commit_sha(run)
    inputs_digest = current_inputs_digest(run, task)
    check_name = fetch_str(attrs, :check_name) || (task && task.check_name)
    runner_profile = fetch_str(attrs, :runner_profile) || Policy.default_profile()
    ttl_sec = clamp_ttl(fetch_int(attrs, :ttl_sec) || Keyword.get(opts, :ttl_sec))
    expires_at = resolve_expires_at(attrs, now_utc, ttl_sec)
    action_type = fetch_str(attrs, :action_type) || default_action_type(decision_kind)
    resource_canonical = normalize_resource_map(fetch_any(attrs, :resource_canonical) || fetch_any(attrs, :resource))
    target_revision_sha = fetch_str(attrs, :target_revision_sha)
    agent_rationale = sanitize_agent_rationale(fetch_str(attrs, :agent_rationale) || fetch_str(attrs, :reason))

    {exact_op, leaves_machine, test_receives, default_remediation} =
      server_descriptions_for_kind(decision_kind, run, task, resource_canonical, attrs)

    binding_digest =
      Policy.compute_request_binding_digest(%{
        run_id: run.id,
        task_id: task && task.id,
        attempt_id: attempt_id,
        check_name: check_name,
        base_commit_sha: run.base_commit_sha,
        candidate_commit_sha: active_sha,
        target_revision_sha: target_revision_sha,
        inputs_digest: inputs_digest,
        policy_version: project.policy_version,
        runner_profile: runner_profile,
        action_type: action_type,
        resource_canonical: resource_canonical
      })

    decision_attrs = %{
      run_id: run.id,
      task_id: task && task.id,
      attempt_id: attempt_id,
      decision_kind: decision_kind,
      policy_outcome: "approval_needed",
      check_name: check_name,
      runner_profile: runner_profile,
      policy_version: project.policy_version,
      base_commit_sha: run.base_commit_sha,
      candidate_commit_sha: active_sha,
      target_revision_sha: target_revision_sha,
      inputs_digest: inputs_digest,
      request_binding_digest: binding_digest,
      action_type: action_type,
      resource_canonical: resource_canonical,
      exact_operation: exact_op,
      what_leaves_machine: leaves_machine,
      what_test_receives: test_receives,
      agent_rationale: agent_rationale,
      blocker_remediation: fetch_str(attrs, :blocker_remediation) || default_remediation,
      status: "pending",
      expires_at: expires_at
    }

    persist_pending_decision(repo, run, task, attempt_id, decision_attrs, now_utc, opts, broadcast?)
  end

  defp persist_pending_decision(repo, run, task, attempt_id, decision_attrs, now_utc, opts, broadcast?) do
    actor = Keyword.get(opts, :actor, "system") |> to_string()
    now_iso = Validations.iso8601_usec(now_utc)

    tx_result =
      run_in_immediate_tx(repo, fn ->
        # Deduplicate pending decision by (run_id, request_binding_digest)
        existing =
          PendingDecision
          |> where(
            [d],
            d.run_id == ^run.id and
              d.request_binding_digest == ^decision_attrs.request_binding_digest and
              d.status == "pending"
          )
          |> repo.one()

        case existing do
          %PendingDecision{} = found ->
            {:ok, {:deduped, found}}

          nil ->
            changeset = PendingDecision.changeset(%PendingDecision{}, decision_attrs)

            case repo.insert(changeset) do
              {:ok, %PendingDecision{} = decision} ->
                if task do
                  transition_task_for_decision!(repo, task, attempt_id, "awaiting_approval", nil, now_iso, now_utc)
                end

                event =
                  Events.append_event!(
                    run.id,
                    %{
                      event_type: "decision_requested",
                      entity_type: "pending_decision",
                      entity_id: decision.id,
                      actor: actor,
                      occurred_at: now_utc,
                      payload: %{
                        decision_id: decision.id,
                        decision_kind: decision.decision_kind,
                        task_id: decision.task_id,
                        check_name: decision.check_name,
                        request_binding_digest: decision.request_binding_digest,
                        expires_at: Validations.iso8601_usec(decision.expires_at)
                      }
                    },
                    repo: repo
                  )

                {:ok, {:created, decision, event}}

              {:error, cs} ->
                {:error, cs}
            end
        end
      end)

    case tx_result do
      {:ok, {:deduped, decision}} ->
        {:ok, decision}

      {:ok, {:created, decision, event}} ->
        if broadcast? and not repo.in_transaction?() do
          Events.broadcast_after_commit(event)
        end

        {:ok, decision}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp persist_blocked_decision(repo, run, project, task, attempt_id, attrs, policy_decision, now_utc, opts, broadcast?) do
    active_sha = active_commit_sha(run)
    inputs_digest = current_inputs_digest(run, task)
    actor = Keyword.get(opts, :actor, "system") |> to_string()
    now_iso = Validations.iso8601_usec(now_utc)

    decision_kind =
      case resolve_decision_kind(attrs) do
        kind when is_binary(kind) -> kind
        _ -> "test_access_fetch"
      end

    pd = if match?(%PolicyDecision{}, policy_decision), do: policy_decision, else: nil

    policy_rule =
      (pd && pd.policy_rule) ||
        fetch_any(attrs, :policy_rule) ||
        :policy_prohibited

    reason =
      (pd && non_blank(pd.reason)) ||
        fetch_str(attrs, :reason) ||
        fetch_str(attrs, :exact_operation) ||
        "Action blocked unconditionally by policy (#{policy_rule})."

    remediation =
      (pd && non_blank(pd.remediation)) ||
        fetch_str(attrs, :blocker_remediation) ||
        fetch_str(attrs, :remediation) ||
        "Attach an approved sanitized local snapshot or adjust project policy in Setup."

    check_name = (pd && pd.check_name) || fetch_str(attrs, :check_name) || (task && task.check_name)
    runner_profile = (pd && pd.profile) || fetch_str(attrs, :runner_profile) || Policy.default_profile()
    action_type = fetch_str(attrs, :action_type) || "blocked_policy_request"

    resource_canonical =
      attrs
      |> fetch_any(:resource_canonical)
      |> case do
        nil -> fetch_any(attrs, :resource) || fetch_any(attrs, :external_resource) || %{}
        other -> other
      end
      |> normalize_resource_map()
      |> Map.put_new("policy_rule", to_string(policy_rule))
      |> Map.put_new("reason", Redactor.redact(reason))

    agent_rationale =
      sanitize_agent_rationale(
        (pd && pd.agent_rationale) ||
          fetch_str(attrs, :agent_rationale) ||
          fetch_str(attrs, :purpose)
      )

    # Blocked records carry a unique binding digest incorporating a nonce if needed,
    # though idx_decisions_dedup_pending only indexes status = 'pending'.
    binding_digest =
      Policy.compute_request_binding_digest(%{
        run_id: run.id,
        task_id: task && task.id,
        attempt_id: attempt_id,
        check_name: check_name,
        base_commit_sha: run.base_commit_sha,
        candidate_commit_sha: active_sha,
        target_revision_sha: nil,
        inputs_digest: inputs_digest,
        policy_version: project.policy_version,
        runner_profile: runner_profile,
        action_type: action_type,
        resource_canonical: resource_canonical
      })

    decision_attrs = %{
      run_id: run.id,
      task_id: task && task.id,
      attempt_id: attempt_id,
      decision_kind: decision_kind,
      policy_outcome: "blocked",
      check_name: check_name,
      runner_profile: runner_profile,
      policy_version: project.policy_version,
      base_commit_sha: run.base_commit_sha,
      candidate_commit_sha: active_sha,
      target_revision_sha: nil,
      inputs_digest: inputs_digest,
      request_binding_digest: binding_digest,
      action_type: action_type,
      resource_canonical: resource_canonical,
      exact_operation: "Blocked by policy (`#{policy_rule}`): #{Redactor.redact(reason)}",
      what_leaves_machine: "Nothing leaves the machine. Action is prohibited by policy and cannot be overridden.",
      what_test_receives: "Nothing. Execution is blocked by policy.",
      agent_rationale: agent_rationale,
      blocker_remediation: Redactor.redact(remediation),
      status: "blocked_no_override",
      expires_at: now_utc
    }

    tx_result =
      run_in_immediate_tx(repo, fn ->
        changeset = PendingDecision.changeset(%PendingDecision{}, decision_attrs)

        case repo.insert(changeset) do
          {:ok, %PendingDecision{} = decision} ->
            if task do
              transition_task_for_decision!(repo, task, attempt_id, "blocked", "unverified", now_iso, now_utc)
            end

            event =
              Events.append_event!(
                run.id,
                %{
                  event_type: "decision_blocked",
                  entity_type: "pending_decision",
                  entity_id: decision.id,
                  actor: actor,
                  occurred_at: now_utc,
                  payload: %{
                    decision_id: decision.id,
                    decision_kind: decision.decision_kind,
                    task_id: decision.task_id,
                    policy_rule: to_string(policy_rule),
                    reason: Redactor.redact(reason),
                    blocker_remediation: Redactor.redact(remediation)
                  }
                },
                repo: repo
              )

            {:ok, {decision, event}}

          {:error, cs} ->
            {:error, cs}
        end
      end)

    case tx_result do
      {:ok, {decision, event}} ->
        if broadcast? and not repo.in_transaction?() do
          Events.broadcast_after_commit(event)
        end

        {:ok, decision}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Decide Transaction Internals (§3.4(c))
  # ---------------------------------------------------------------------------

  defp do_decide_tx(repo, actor, decision_id, normalized_action, raw_action, params, now_utc, opts) do
    case repo.get(PendingDecision, decision_id) do
      nil ->
        {:error, :not_found}

      %PendingDecision{} = decision ->
        param_run_id = fetch_str(params, :run_id)

        if is_binary(param_run_id) and param_run_id != decision.run_id do
          {:error, :not_found}
        else
          run_id = decision.run_id
          scope_key = "run:#{run_id}"
          request_id = fetch_str(params, :request_id) || "req_#{Validations.uuid7()}"

          payload_digest =
            Events.payload_digest(%{
              decision_id: decision_id,
              action: to_string(raw_action),
              expected_binding_digest: fetch_str(params, :expected_binding_digest),
              expected_policy_version: fetch_int(params, :expected_policy_version),
              note: fetch_str(params, :decision_note) || fetch_str(params, :note),
              delta: fetch_int(params, :delta) || fetch_int(params, :opus_turns_delta)
            })

          case Events.check_command_receipt(scope_key, request_id, payload_digest, repo: repo) do
            {:error, :request_id_conflict} ->
              {:error, :request_id_conflict}

            {:replayed, existing_receipt} ->
              handle_receipt_replay(repo, decision, existing_receipt)

            :miss ->
              evaluate_and_apply_decision(
                repo,
                actor,
                decision,
                normalized_action,
                raw_action,
                params,
                scope_key,
                request_id,
                payload_digest,
                now_utc,
                opts
              )
          end
        end
    end
  end

  defp handle_receipt_replay(repo, decision, receipt) do
    decoded =
      case Events.decode_receipt_response(receipt) do
        {:ok, map} when is_map(map) -> map
        _ -> %{}
      end

    if receipt.outcome == "accepted" do
      ext_action =
        if decision.consumed_external_action_id do
          repo.get(ExternalAction, decision.consumed_external_action_id)
        else
          nil
        end

      {:ok,
       {:replayed_ok,
        %{
          decision: decision,
          external_action: ext_action,
          response: decoded
        }}}
    else
      reason = decode_rejected_reason(decoded)
      {:ok, {:replayed_error, reason}}
    end
  end

  defp evaluate_and_apply_decision(
         repo,
         actor,
         decision,
         normalized_action,
         raw_action,
         params,
         scope_key,
         request_id,
         payload_digest,
         now_utc,
         opts
       ) do
    run_id = decision.run_id
    now_iso = Validations.iso8601_usec(now_utc)

    cond do
      # 1. Unconditional blocked_no_override guard — NO override permitted under any action
      decision.policy_outcome == "blocked" or decision.status == "blocked_no_override" ->
        record_receipt!(repo, scope_key, request_id, run_id, actor, "decision_override_attempt", payload_digest, "rejected", %{
          "error" => "policy_blocked_no_override",
          "decision_id" => decision.id,
          "attempted_action" => to_string(raw_action)
        })

        event =
          Events.append_event!(
            run_id,
            %{
              event_type: "decision_override_rejected",
              entity_type: "pending_decision",
              entity_id: decision.id,
              actor: actor.id,
              occurred_at: now_utc,
              payload: %{
                decision_id: decision.id,
                attempted_action: to_string(raw_action),
                reason: "policy_blocked_no_override"
              }
            },
            repo: repo
          )

        {:ok, {:rejected, :policy_blocked_no_override, [event]}}

      # 2. Validate action is known & valid for decision_kind
      normalized_action not in @supported_actions ->
        record_receipt!(repo, scope_key, request_id, run_id, actor, "decision_decide", payload_digest, "rejected", %{
          "error" => "invalid_action",
          "action" => to_string(raw_action)
        })

        {:ok, {:rejected, {:invalid_action, raw_action}, []}}

      not action_allowed_for_kind?(normalized_action, decision.decision_kind) ->
        record_receipt!(repo, scope_key, request_id, run_id, actor, "decision_decide", payload_digest, "rejected", %{
          "error" => "invalid_action_for_decision_kind",
          "action" => Atom.to_string(normalized_action),
          "decision_kind" => decision.decision_kind
        })

        {:ok, {:rejected, :invalid_action_for_decision_kind, []}}

      # 3. Single-use barrier
      decision.status != "pending" ->
        record_receipt!(repo, scope_key, request_id, run_id, actor, "decision_#{normalized_action}", payload_digest, "rejected", %{
          "error" => "already_decided",
          "status" => decision.status
        })

        {:ok, {:rejected, {:already_decided, decision.status}, []}}

      true ->
        run = repo.get!(Run, run_id)
        project = repo.get!(Project, run.project_id)
        task = if decision.task_id, do: repo.get(Task, decision.task_id), else: nil
        drift = detect_drift(decision, run, project, task, params, normalized_action, opts)

        cond do
          # 4. Expiry check (handles both task-scoped and nullable task_id decisions!)
          DateTime.compare(now_utc, decision.expires_at) != :lt ->
            %{num_rows: _} =
              repo.query!(
                "UPDATE pending_decisions SET status = 'expired', updated_at = ?1 WHERE id = ?2 AND status = 'pending'",
                [now_iso, decision.id]
              )

            if task do
              repo.query!(
                """
                UPDATE tasks
                SET status = 'blocked',
                    finding_status = 'unverified',
                    updated_at = ?1
                WHERE id = ?2
                """,
                [now_iso, task.id]
              )
            end

            event =
              Events.append_event!(
                run_id,
                %{
                  event_type: "decision_expired",
                  entity_type: "pending_decision",
                  entity_id: decision.id,
                  actor: actor.id,
                  occurred_at: now_utc,
                  payload: %{
                    decision_id: decision.id,
                    task_id: decision.task_id,
                    expires_at: Validations.iso8601_usec(decision.expires_at)
                  }
                },
                repo: repo
              )

            record_receipt!(repo, scope_key, request_id, run_id, actor, "decision_#{normalized_action}", payload_digest, "rejected", %{
              "error" => "decision_expired",
              "decision_id" => decision.id
            })

            {:ok, {:rejected, :decision_expired, [event]}}

          # 5. Live cryptographic binding & drift check
          drift != :ok ->
            {:drift, drift_reason} = drift
            drift_reason_str = format_drift_reason(drift_reason)

            repo.query!(
              "UPDATE pending_decisions SET status = 'invalidated', updated_at = ?1 WHERE id = ?2 AND status = 'pending'",
              [now_iso, decision.id]
            )

            event =
              Events.append_event!(
                run_id,
                %{
                  event_type: "decision_invalidated",
                  entity_type: "pending_decision",
                  entity_id: decision.id,
                  actor: actor.id,
                  occurred_at: now_utc,
                  payload: %{
                    decision_id: decision.id,
                    task_id: decision.task_id,
                    reason: drift_reason_str
                  }
                },
                repo: repo
              )

            record_receipt!(repo, scope_key, request_id, run_id, actor, "decision_#{normalized_action}", payload_digest, "rejected", %{
              "error" => "decision_invalidated_drift",
              "reason" => drift_reason_str
            })

            {:ok, {:rejected, :decision_invalidated_drift, [event]}}

          # 6. Restart reconciliation barrier
          has_uncertain_external_action?(repo, run_id, decision.task_id, decision.id) ->
            record_receipt!(repo, scope_key, request_id, run_id, actor, "decision_#{normalized_action}", payload_digest, "rejected", %{
              "error" => "reconcile_uncertain_fetch_first",
              "decision_id" => decision.id
            })

            {:ok, {:rejected, :reconcile_uncertain_fetch_first, []}}

          # 7. Atomic consumption / denial
          true ->
            apply_decision_transition(
              repo,
              actor,
              decision,
              run,
              task,
              normalized_action,
              params,
              scope_key,
              request_id,
              payload_digest,
              now_utc,
              now_iso
            )
        end
    end
  end

  defp apply_decision_transition(
         repo,
         actor,
         decision,
         _run,
         _task,
         :fetch_once,
         params,
         scope_key,
         request_id,
         payload_digest,
         now_utc,
         now_iso
       ) do
    run_id = decision.run_id
    note = fetch_str(params, :decision_note) || fetch_str(params, :note)

    idem_key =
      Validations.sha256_hex(
        "connector_fetch:#{run_id}:#{decision.id}:#{decision.request_binding_digest}"
      )

    ext_id = Validations.uuid7()

    ext_changeset =
      ExternalAction.changeset(%ExternalAction{}, %{
        id: ext_id,
        run_id: run_id,
        task_id: decision.task_id,
        attempt_id: decision.attempt_id,
        pending_decision_id: decision.id,
        action_kind: "connector_fetch",
        idempotency_key: idem_key,
        candidate_commit_sha: decision.candidate_commit_sha,
        target_params_json: decision.resource_canonical,
        status: "planned"
      })

    case repo.insert(ext_changeset) do
      {:ok, %ExternalAction{} = ext_action} ->
        %{num_rows: changed} =
          repo.query!(
            """
            UPDATE pending_decisions
            SET status = 'approved_consumed',
                decided_by = ?1,
                decided_at = ?2,
                decision_request_id = ?3,
                decision_note = ?4,
                consumed_external_action_id = ?5,
                updated_at = ?2
            WHERE id = ?6 AND status = 'pending'
            """,
            [actor.id, now_iso, request_id, note, ext_action.id, decision.id]
          )

        if changed != 1 do
          repo.rollback({:already_decided, "approved_consumed"})
        end

        updated_decision = repo.get!(PendingDecision, decision.id)

        event =
          Events.append_event!(
            run_id,
            %{
              event_type: "decision_approved",
              entity_type: "pending_decision",
              entity_id: decision.id,
              actor: actor.id,
              occurred_at: now_utc,
              payload: %{
                decision_id: decision.id,
                decision_kind: decision.decision_kind,
                action: "fetch_once",
                task_id: decision.task_id,
                external_action_id: ext_action.id,
                idempotency_key: idem_key,
                request_binding_digest: decision.request_binding_digest
              }
            },
            repo: repo
          )

        record_receipt!(repo, scope_key, request_id, run_id, actor, "decision_fetch_once", payload_digest, "accepted", %{
          "decision_id" => decision.id,
          "status" => "approved_consumed",
          "external_action_id" => ext_action.id
        })

        {:ok, {:fetch_once_approved, updated_decision, ext_action, event}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp apply_decision_transition(
         repo,
         actor,
         decision,
         run,
         task,
         :approve_once,
         params,
         scope_key,
         request_id,
         payload_digest,
         now_utc,
         now_iso
       ) do
    run_id = decision.run_id
    note = fetch_str(params, :decision_note) || fetch_str(params, :note)

    %{num_rows: changed} =
      repo.query!(
        """
        UPDATE pending_decisions
        SET status = 'approved_consumed',
            decided_by = ?1,
            decided_at = ?2,
            decision_request_id = ?3,
            decision_note = ?4,
            updated_at = ?2
        WHERE id = ?5 AND status = 'pending'
        """,
        [actor.id, now_iso, request_id, note, decision.id]
      )

    if changed != 1 do
      repo.rollback({:already_decided, "approved_consumed"})
    end

    apply_approve_once_effect!(repo, decision, run, task, params, now_iso)

    updated_decision = repo.get!(PendingDecision, decision.id)

    event =
      Events.append_event!(
        run_id,
        %{
          event_type: "decision_approved",
          entity_type: "pending_decision",
          entity_id: decision.id,
          actor: actor.id,
          occurred_at: now_utc,
          payload: %{
            decision_id: decision.id,
            decision_kind: decision.decision_kind,
            action: "approve_once",
            task_id: decision.task_id,
            candidate_commit_sha: decision.candidate_commit_sha
          }
        },
        repo: repo
      )

    record_receipt!(repo, scope_key, request_id, run_id, actor, "decision_approve_once", payload_digest, "accepted", %{
      "decision_id" => decision.id,
      "status" => "approved_consumed"
    })

    {:ok, {:decided, updated_decision, event, true}}
  end

  defp apply_decision_transition(
         repo,
         actor,
         decision,
         _run,
         task,
         :deny,
         params,
         scope_key,
         request_id,
         payload_digest,
         now_utc,
         now_iso
       ) do
    run_id = decision.run_id
    note = fetch_str(params, :decision_note) || fetch_str(params, :note)

    remediation =
      decision.blocker_remediation ||
        "Access denied. Dependent check left unverified while independent work continues; attach an approved local sanitized snapshot to verify offline."

    %{num_rows: changed} =
      repo.query!(
        """
        UPDATE pending_decisions
        SET status = 'denied',
            decided_by = ?1,
            decided_at = ?2,
            decision_request_id = ?3,
            decision_note = ?4,
            blocker_remediation = ?5,
            updated_at = ?2
        WHERE id = ?6 AND status = 'pending'
        """,
        [actor.id, now_iso, request_id, note, remediation, decision.id]
      )

    if changed != 1 do
      repo.rollback({:already_decided, "denied"})
    end

    # Only block the dependent task; leave all independent tasks untouched!
    if task do
      repo.query!(
        """
        UPDATE tasks
        SET status = 'blocked',
            finding_status = 'unverified',
            updated_at = ?1
        WHERE id = ?2
        """,
        [now_iso, task.id]
      )
    end

    updated_decision = repo.get!(PendingDecision, decision.id)

    event =
      Events.append_event!(
        run_id,
        %{
          event_type: "decision_denied",
          entity_type: "pending_decision",
          entity_id: decision.id,
          actor: actor.id,
          occurred_at: now_utc,
          payload: %{
            decision_id: decision.id,
            decision_kind: decision.decision_kind,
            action: "deny",
            task_id: decision.task_id,
            blocker_remediation: remediation
          }
        },
        repo: repo
      )

    record_receipt!(repo, scope_key, request_id, run_id, actor, "decision_deny", payload_digest, "accepted", %{
      "decision_id" => decision.id,
      "status" => "denied"
    })

    {:ok, {:decided, updated_decision, event, true}}
  end

  defp apply_approve_once_effect!(repo, decision, run, task, params, now_iso) do
    active_sha = active_commit_sha(run)

    case decision.decision_kind do
      "human_critical_review" ->
        repo.query!(
          """
          UPDATE runs
          SET human_critical_review_candidate_sha = ?1,
              updated_at = ?2
          WHERE id = ?3
          """,
          [active_sha, now_iso, run.id]
        )

      "budget_increase" ->
        delta =
          fetch_int(params, :delta) ||
            fetch_int(params, :opus_turns_delta) ||
            extract_delta_from_resource(decision.resource_canonical) ||
            1

        if delta < 1 do
          repo.rollback(:invalid_budget_delta)
        end

        repo.query!(
          """
          UPDATE runs
          SET opus_turn_allowance = opus_turn_allowance + ?1,
              updated_at = ?2
          WHERE id = ?3
          """,
          [delta, now_iso, run.id]
        )

      kind when kind in ["git_publish_pr", "scope_expansion", "effort_mismatch_fallback"] ->
        if task do
          repo.query!(
            """
            UPDATE tasks
            SET status = 'ready',
                updated_at = ?1
            WHERE id = ?2 AND status = 'awaiting_approval'
            """,
            [now_iso, task.id]
          )
        end

      _ ->
        :ok
    end

    :ok
  end

  # ---------------------------------------------------------------------------
  # Post-Commit Fetch Execution & Finalization
  # ---------------------------------------------------------------------------

  defp handle_post_commit_fetch(decision, ext_action, event, repo, opts) do
    case Keyword.get(opts, :execute_fetch, :sync) do
      false ->
        {:ok, %{decision: decision, external_action: ext_action, event: event, replayed: false}}

      :async ->
        dynamic_repo = capture_dynamic_repo(repo)
        async_opts = Keyword.put(opts, :dynamic_repo, dynamic_repo)

        start_async_fetch(decision.id, repo, async_opts)
        {:ok, %{decision: decision, external_action: ext_action, event: event, replayed: false}}

      _sync ->
        case execute_approved_fetch(decision.id, opts) do
          {:ok, fetch_info} ->
            {:ok,
             %{
               decision: decision,
               external_action: fetch_info.external_action,
               artifact: fetch_info[:artifact],
               fetch_result: fetch_info[:fetch_result],
               event: event,
               fetch_event: fetch_info[:event],
               replayed: false
             }}

          {:error, reason} ->
            {:error, {:fetch_failed, reason}}
        end
    end
  end

  defp start_async_fetch(decision_id, repo, opts) do
    fun = fn ->
      with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
        _ = execute_approved_fetch(decision_id, opts)
        :ok
      end)
    end

    if Process.whereis(Beam.AsyncTasks) do
      _ = Elixir.Task.Supervisor.start_child(Beam.AsyncTasks, fun)
    else
      _ = Kernel.spawn(fun)
    end

    :ok
  end

  defp prepare_fetch_in_flight(repo, decision_id, now_utc) do
    case repo.get(PendingDecision, decision_id) do
      nil ->
        {:error, :not_found}

      %PendingDecision{decision_kind: kind} when kind != "test_access_fetch" ->
        {:error, :not_a_fetch_decision}

      %PendingDecision{status: status} when status != "approved_consumed" ->
        {:error, {:decision_not_approved, status}}

      %PendingDecision{} = decision ->
        ext_action = load_fetch_external_action(repo, decision)

        case ext_action do
          nil ->
            {:error, :external_action_not_found}

          %ExternalAction{status: "succeeded"} = done ->
            artifact = if done.stored_artifact_id, do: repo.get(ArtifactRecord, done.stored_artifact_id), else: nil
            {:ok, {:already_succeeded, decision, done, artifact}}

          %ExternalAction{status: "uncertain_needs_reconcile"} ->
            {:error, :reconcile_uncertain_fetch_first}

          %ExternalAction{status: "in_flight"} ->
            {:error, :fetch_already_in_flight}

          %ExternalAction{status: status} when status in ["failed", "aborted"] ->
            {:error, {:external_action_terminal, status}}

          %ExternalAction{status: "planned"} = planned ->
            now_iso = Validations.iso8601_usec(now_utc)

            %{num_rows: changed} =
              repo.query!(
                """
                UPDATE external_actions
                SET status = 'in_flight',
                    dispatched_at = ?1,
                    updated_at = ?1
                WHERE id = ?2 AND status = 'planned'
                """,
                [now_iso, planned.id]
              )

            if changed != 1 do
              {:error, :fetch_already_in_flight}
            else
              {:ok, {:ready_to_fetch, decision, repo.get!(ExternalAction, planned.id)}}
            end
        end
    end
  end

  defp run_connector_fetch_and_finalize(repo, decision, ext_action, opts, broadcast?) do
    target_params = decode_json_map(ext_action.target_params_json)
    connector_opts = Keyword.get(opts, :connector_opts, [])

    connector_opts =
      if Keyword.has_key?(opts, :fixtures_dir) do
        Keyword.put(connector_opts, :fixtures_dir, Keyword.get(opts, :fixtures_dir))
      else
        connector_opts
      end

    connector_opts =
      if Keyword.has_key?(opts, :connector_adapter) do
        Keyword.put(connector_opts, :connector_adapter, Keyword.get(opts, :connector_adapter))
      else
        connector_opts
      end

    fetch_spec =
      target_params
      |> Map.put("external_action_id", ext_action.id)
      |> Map.put("run_id", ext_action.run_id)
      |> Map.put("task_id", ext_action.task_id)
      |> Map.put("check_name", decision.check_name)
      |> maybe_put_map("fixtures_dir", Keyword.get(opts, :fixtures_dir))
      |> maybe_put_map("max_bytes", Keyword.get(opts, :max_bytes))

    # Execute trusted connector strictly OUTSIDE any SQLite transaction!
    case Source.fetch_pinned(fetch_spec, connector_opts) do
      {:ok, %FetchResult{} = fetch_result} ->
        case verify_fetched_fixture_on_disk(fetch_result, fetch_spec, connector_opts) do
          :ok ->
            now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

            tx_res =
              run_in_immediate_tx(repo, fn ->
                finalize_connector_fetch_tx(repo, ext_action, decision, fetch_result, now_utc, false)
              end)

            case tx_res do
              {:ok, %{event: event} = result} ->
                if broadcast? and event, do: Events.broadcast_after_commit(event)
                safe_kick_scheduler(ext_action.run_id, repo, opts)
                {:ok, result}

              {:error, reason} ->
                {:error, reason}
            end

          {:error, reason} ->
            mark_fetch_failed(repo, ext_action, reason, opts, broadcast?)
        end

      {:error, reason} ->
        mark_fetch_failed(repo, ext_action, reason, opts, broadcast?)
    end
  end

  defp verify_fetched_fixture_on_disk(%FetchResult{} = res, fetch_spec, connector_opts) do
    with {:ok, raw} <- File.read(res.fixture_path),
         {:ok, validated} <- Source.validate_payload(raw, fetch_spec, connector_opts),
         true <- validated.content_sha256 == res.content_sha256 and validated.byte_size == res.byte_size do
      :ok
    else
      {:error, reason} -> {:error, {:fixture_verification_failed, reason}}
      false -> {:error, {:fixture_verification_failed, :digest_or_size_mismatch}}
    end
  end

  defp finalize_connector_fetch_tx(repo, ext_action, decision, %FetchResult{} = fetch_result, now_utc, reconciled?) do
    now_iso = Validations.iso8601_usec(now_utc)
    max_bytes = max(fetch_result.byte_size, @default_fixture_max_bytes)

    artifact_cs =
      ArtifactRecord.changeset(%ArtifactRecord{}, %{
        id: Validations.uuid7(),
        run_id: ext_action.run_id,
        task_id: ext_action.task_id,
        attempt_id: ext_action.attempt_id,
        artifact_kind: "fetched_fixture",
        storage_path: fetch_result.fixture_path,
        content_type: content_type_for_format(fetch_result.format),
        sha256_digest: fetch_result.content_sha256,
        byte_size: fetch_result.byte_size,
        max_bytes_limit: max_bytes,
        was_truncated: false,
        redaction_status: "verified_clean",
        redaction_rules_version: 1,
        retention_expires_at: DateTime.add(now_utc, @fixture_retention_days * 86_400, :second),
        created_at: now_utc
      })

    case repo.insert(artifact_cs) do
      {:ok, %ArtifactRecord{} = artifact} ->
        reconciled_at_iso = if reconciled?, do: now_iso, else: nil

        repo.query!(
          """
          UPDATE external_actions
          SET status = 'succeeded',
              external_ref = ?1,
              payload_digest = ?2,
              payload_bytes = ?3,
              stored_artifact_id = ?4,
              completed_at = ?5,
              reconciled_at = COALESCE(?6, reconciled_at),
              updated_at = ?5
          WHERE id = ?7
          """,
          [
            fetch_result.fixture_path,
            fetch_result.content_sha256,
            fetch_result.byte_size,
            artifact.id,
            now_iso,
            reconciled_at_iso,
            ext_action.id
          ]
        )

        if ext_action.task_id do
          attach_fixture_and_ready_task!(repo, ext_action, decision, artifact, fetch_result, now_iso)
        end

        event_type = if reconciled?, do: "connector_fetch_reconciled", else: "connector_fetch_succeeded"

        event =
          Events.append_event!(
            ext_action.run_id,
            %{
              event_type: event_type,
              entity_type: "external_action",
              entity_id: ext_action.id,
              actor: if(reconciled?, do: "reconciler", else: "connector"),
              occurred_at: now_utc,
              payload: %{
                external_action_id: ext_action.id,
                pending_decision_id: decision.id,
                task_id: ext_action.task_id,
                artifact_id: artifact.id,
                payload_digest: fetch_result.content_sha256,
                payload_bytes: fetch_result.byte_size,
                reconciled_from_receipt: reconciled?
              }
            },
            repo: repo
          )

        {:ok,
         %{
           external_action: repo.get!(ExternalAction, ext_action.id),
           artifact: artifact,
           fetch_result: fetch_result,
           event: event
         }}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp attach_fixture_and_ready_task!(repo, ext_action, decision, artifact, fetch_result, now_iso) do
    case repo.get(Task, ext_action.task_id) do
      nil ->
        :ok

      %Task{} = task ->
        existing_refs = decode_json_list(task.input_refs_json)

        fixture_ref = %{
          "kind" => "fetched_fixture",
          "host_path" => fetch_result.fixture_path,
          "mount_as" => fixture_mount_as(fetch_result.resource_canonical),
          "sha256" => fetch_result.content_sha256,
          "byte_size" => fetch_result.byte_size,
          "artifact_id" => artifact.id,
          "external_action_id" => ext_action.id,
          "pending_decision_id" => decision.id,
          "read_only" => true
        }

        updated_refs =
          if Enum.any?(existing_refs, fn r -> is_map(r) and r["external_action_id"] == ext_action.id end) do
            existing_refs
          else
            existing_refs ++ [fixture_ref]
          end

        new_status = if task.status == "awaiting_approval", do: "ready", else: task.status

        repo.query!(
          """
          UPDATE tasks
          SET input_refs_json = ?1,
              status = ?2,
              updated_at = ?3
          WHERE id = ?4
          """,
          [Jason.encode!(updated_refs), new_status, now_iso, task.id]
        )

        :ok
    end
  end

  defp mark_fetch_failed(repo, ext_action, reason, opts, broadcast?) do
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    now_iso = Validations.iso8601_usec(now_utc)
    summary = reason |> inspect() |> Redactor.redact()

    tx_res =
      run_in_immediate_tx(repo, fn ->
        repo.query!(
          """
          UPDATE external_actions
          SET status = 'failed',
              error_summary = ?1,
              completed_at = ?2,
              updated_at = ?2
          WHERE id = ?3
          """,
          [summary, now_iso, ext_action.id]
        )

        if ext_action.task_id do
          repo.query!(
            """
            UPDATE tasks
            SET status = 'blocked',
                finding_status = 'unverified',
                updated_at = ?1
            WHERE id = ?2 AND status = 'awaiting_approval'
            """,
            [now_iso, ext_action.task_id]
          )
        end

        event =
          Events.append_event!(
            ext_action.run_id,
            %{
              event_type: "connector_fetch_failed",
              entity_type: "external_action",
              entity_id: ext_action.id,
              actor: "connector",
              occurred_at: now_utc,
              payload: %{
                external_action_id: ext_action.id,
                task_id: ext_action.task_id,
                error: summary
              }
            },
            repo: repo
          )

        {:ok, event}
      end)

    case tx_res do
      {:ok, event} ->
        if broadcast?, do: Events.broadcast_after_commit(event)
        {:error, reason}

      {:error, _} ->
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Drift Detection, Task Transition & DB Helpers
  # ---------------------------------------------------------------------------

  defp detect_drift(decision, run, project, task, params, action, opts) do
    expected_digest = fetch_str(params, :expected_binding_digest)
    expected_policy_version = fetch_int(params, :expected_policy_version)
    require_digest? = Keyword.get(opts, :require_binding_digest, false)
    active_sha = active_commit_sha(run)
    live_inputs_digest = current_inputs_digest(run, task)

    cond do
      require_digest? and action in [:fetch_once, :approve_once] and is_nil(expected_digest) ->
        {:drift, :missing_expected_binding_digest}

      is_binary(expected_digest) and expected_digest != decision.request_binding_digest ->
        {:drift, :binding_digest_mismatch}

      is_integer(expected_policy_version) and expected_policy_version != decision.policy_version ->
        {:drift, :expected_policy_version_mismatch}

      project.policy_version != decision.policy_version ->
        {:drift, :policy_version_changed}

      run.base_commit_sha != decision.base_commit_sha ->
        {:drift, :base_commit_changed}

      active_sha != decision.candidate_commit_sha ->
        {:drift, :candidate_commit_changed}

      live_inputs_digest != decision.inputs_digest ->
        {:drift, :inputs_changed}

      task != nil and task.status != "awaiting_approval" ->
        {:drift, {:task_status_changed, task.status}}

      true ->
        :ok
    end
  end

  defp has_uncertain_external_action?(repo, run_id, task_id, decision_id) do
    %{rows: [[flag]]} =
      repo.query!(
        """
        SELECT EXISTS (
          SELECT 1
          FROM external_actions
          WHERE run_id = ?1
            AND status = 'uncertain_needs_reconcile'
            AND ((?2 IS NOT NULL AND task_id = ?2) OR pending_decision_id = ?3)
        )
        """,
        [run_id, task_id, decision_id]
      )

    flag == 1
  end

  defp transition_task_for_decision!(repo, task, attempt_id, new_status, new_finding_status, now_iso, now_utc) do
    if new_finding_status do
      repo.query!(
        """
        UPDATE tasks
        SET status = ?1,
            finding_status = ?2,
            active_attempt_id = CASE WHEN ?3 IS NOT NULL AND active_attempt_id = ?3 THEN NULL ELSE active_attempt_id END,
            updated_at = ?4
        WHERE id = ?5
        """,
        [new_status, new_finding_status, attempt_id, now_iso, task.id]
      )
    else
      repo.query!(
        """
        UPDATE tasks
        SET status = ?1,
            active_attempt_id = CASE WHEN ?2 IS NOT NULL AND active_attempt_id = ?2 THEN NULL ELSE active_attempt_id END,
            updated_at = ?3
        WHERE id = ?4
        """,
        [new_status, attempt_id, now_iso, task.id]
      )
    end

    if is_binary(attempt_id) do
      attempt_outcome = if new_status == "awaiting_approval", do: "awaiting_approval", else: "failed"

      repo.query!(
        """
        UPDATE task_attempts
        SET outcome_status = ?1,
            finished_at = COALESCE(finished_at, ?2)
        WHERE id = ?3 AND outcome_status = 'in_progress'
        """,
        [attempt_outcome, Validations.iso8601_usec(now_utc), attempt_id]
      )

      # Release sandbox_slot immediately when pausing for approval or blocking
      repo.query!(
        """
        UPDATE resource_locks
        SET owner_run_id = NULL,
            owner_task_id = NULL,
            owner_attempt_id = NULL,
            owner_token = NULL,
            acquired_at = NULL,
            lease_expires_at = NULL
        WHERE lock_name = 'sandbox_slot' AND owner_attempt_id = ?1
        """,
        [attempt_id]
      )
    end

    :ok
  end

  defp load_context(repo, run_id, task_id) do
    case repo.get(Run, run_id) do
      nil ->
        {:error, :run_not_found}

      %Run{} = run ->
        project = repo.get!(Project, run.project_id)

        if is_binary(task_id) do
          case repo.get(Task, task_id) do
            %Task{run_id: ^run_id} = task -> {:ok, run, project, task}
            _ -> {:error, :task_not_found}
          end
        else
          {:ok, run, project, nil}
        end
    end
  end

  defp load_fetch_external_action(repo, %PendingDecision{consumed_external_action_id: ext_id} = decision) do
    if is_binary(ext_id) do
      repo.get(ExternalAction, ext_id)
    else
      ExternalAction
      |> where([ea], ea.pending_decision_id == ^decision.id and ea.action_kind == "connector_fetch")
      |> limit(1)
      |> repo.one()
    end
  end

  defp record_receipt!(repo, scope_key, request_id, run_id, actor, command_name, payload_digest, outcome, result_map) do
    case Events.record_command_receipt(
           scope_key,
           request_id,
           command_name,
           result_map,
           repo: repo,
           run_id: run_id,
           actor: actor.id,
           payload_digest: payload_digest,
           outcome: outcome
         ) do
      {:ok, receipt} -> receipt
      {:replayed, receipt} -> receipt
      {:error, reason} -> repo.rollback(reason)
    end
  end

  defp current_inputs_digest(%Run{} = run, nil) do
    run.data_sources_json
    |> decode_json_list()
    |> Policy.compute_inputs_digest()
  end

  defp current_inputs_digest(_run, %Task{} = task) do
    task.input_refs_json
    |> decode_json_list()
    |> Policy.compute_inputs_digest()
  end

  defp active_commit_sha(%Run{candidate_commit_sha: sha}) when is_binary(sha) and sha != "", do: sha
  defp active_commit_sha(%Run{head_commit_sha: sha}), do: sha

  defp server_descriptions_for_kind("human_critical_review", run, _task, _res, _attrs) do
    sha = active_commit_sha(run)
    short = String.slice(sha, 0, 7)

    {
      "Record explicit human Critical review approval for candidate commit `#{short}` (#{sha}).",
      "Nothing leaves the machine. Decision is persisted locally in SQLite.",
      "Unlocks Critical review gate for exact candidate commit `#{short}`.",
      "Review candidate changes in ReviewLive, record human approval, or increase Opus budget (+1 turn)."
    }
  end

  defp server_descriptions_for_kind("budget_increase", run, _task, res, attrs) do
    delta = fetch_int(attrs, :delta) || fetch_int(res, :delta) || 1

    {
      "Increase root run Opus turn allowance by +#{delta} turn(s) (from #{run.opus_turn_allowance} to #{run.opus_turn_allowance + delta}).",
      "Nothing leaves the machine immediately. Future Opus turns remain explicitly gated.",
      "Permits #{delta} additional Opus turn(s) for this run.",
      "Approve to grant +#{delta} Opus turn(s), or Deny to proceed without extra Opus spend."
    }
  end

  defp server_descriptions_for_kind("git_publish_pr", run, _task, res, _attrs) do
    sha = active_commit_sha(run)
    short = String.slice(sha, 0, 7)
    branch = fetch_str(res, :target_branch) || fetch_str(res, :head_branch) || "safe draft branch"

    {
      "Push verified candidate commit `#{short}` (#{sha}) to `#{branch}` and open one Draft Pull Request.",
      "Commits for candidate `#{short}` are pushed to the configured remote draft branch only after Git.Safety verification.",
      "Creates one Draft PR bound by deterministic idempotency key.",
      "Deliver locally to a local branch instead if remote push is not desired."
    }
  end

  defp server_descriptions_for_kind("scope_expansion", _run, task, res, _attrs) do
    target = (task && task.logical_key) || fetch_str(res, :scope) || "proposed scope"

    {
      "Expand authorized execution scope for `#{target}`.",
      "Nothing leaves the machine.",
      "Unblocks scoped task execution under existing sandbox and write-path guardrails.",
      "Deny to keep original scope; independent tasks continue undisturbed."
    }
  end

  defp server_descriptions_for_kind("effort_mismatch_fallback", run, _task, _res, _attrs) do
    {
      "Authorize effort fallback for planner `#{run.active_planner}` (requested effort `#{run.requested_effort}`, active `#{run.active_effort}`).",
      "Nothing leaves the machine. Zero Opus turns are spent silently.",
      "Resumes planning with the explicitly chosen fallback policy.",
      "Deny to keep run paused until ACP effort support is available."
    }
  end

  defp server_descriptions_for_kind(_kind, _run, _task, _res, _attrs) do
    {
      "Authorize scoped run operation.",
      "Nothing leaves the machine.",
      "Unblocks the dependent task.",
      "Deny to leave dependent work blocked while independent tasks continue."
    }
  end

  defp default_action_type("test_access_fetch"), do: "read_file"
  defp default_action_type("git_publish_pr"), do: "git_create_pr"
  defp default_action_type("human_critical_review"), do: "human_critical_review"
  defp default_action_type("budget_increase"), do: "budget_increase"
  defp default_action_type("scope_expansion"), do: "scope_expansion"
  defp default_action_type("effort_mismatch_fallback"), do: "effort_mismatch_fallback"
  defp default_action_type(_), do: "approve_once"

  defp resolve_decision_kind(attrs) do
    case fetch_any(attrs, :decision_kind) do
      nil ->
        if not is_nil(fetch_any(attrs, :resource) || fetch_any(attrs, :external_resource)) do
          "test_access_fetch"
        else
          "scope_expansion"
        end

      kind when is_atom(kind) ->
        Atom.to_string(kind)

      kind when is_binary(kind) ->
        String.trim(kind)

      other ->
        to_string(other)
    end
  end

  defp normalize_action(action) when is_atom(action), do: action
  defp normalize_action("fetch_once"), do: :fetch_once
  defp normalize_action("approve_once"), do: :approve_once
  defp normalize_action("deny"), do: :deny
  defp normalize_action(other), do: other

  defp action_allowed_for_kind?(:deny, _kind), do: true
  defp action_allowed_for_kind?(:fetch_once, "test_access_fetch"), do: true
  defp action_allowed_for_kind?(:approve_once, kind), do: kind in @approve_once_kinds
  defp action_allowed_for_kind?(_, _), do: false

  defp decode_rejected_reason(%{"error" => "policy_blocked_no_override"}), do: :policy_blocked_no_override
  defp decode_rejected_reason(%{"error" => "already_decided", "status" => s}), do: {:already_decided, s}
  defp decode_rejected_reason(%{"error" => "decision_expired"}), do: :decision_expired
  defp decode_rejected_reason(%{"error" => "decision_invalidated_drift"}), do: :decision_invalidated_drift
  defp decode_rejected_reason(%{"error" => "reconcile_uncertain_fetch_first"}), do: :reconcile_uncertain_fetch_first
  defp decode_rejected_reason(%{"error" => "invalid_action_for_decision_kind"}), do: :invalid_action_for_decision_kind
  defp decode_rejected_reason(%{"error" => err}), do: {:rejected, err}
  defp decode_rejected_reason(_), do: :rejected

  defp sanitize_agent_rationale(nil), do: "No rationale provided by agent."

  defp sanitize_agent_rationale(str) when is_binary(str) do
    trimmed = str |> Redactor.redact() |> String.trim()
    if trimmed == "", do: "No rationale provided by agent.", else: trimmed
  end

  defp sanitize_agent_rationale(_), do: "No rationale provided by agent."

  defp fixture_mount_as(%{"path" => path}) when is_binary(path) do
    "/work/fixtures/" <> String.trim_leading(path, "/")
  end

  defp fixture_mount_as(_), do: "/work/fixtures/fetched_fixture"

  defp content_type_for_format(:json), do: "application/json"
  defp content_type_for_format("json"), do: "application/json"
  defp content_type_for_format(_), do: "text/plain"

  defp extract_delta_from_resource(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> fetch_int(map, :delta) || fetch_int(map, :opus_turns_delta)
      _ -> nil
    end
  end

  defp extract_delta_from_resource(_), do: nil

  defp clamp_ttl(val) when is_integer(val), do: val |> max(@min_ttl_sec) |> min(@max_ttl_sec)
  defp clamp_ttl(_), do: @default_ttl_sec

  defp resolve_expires_at(attrs, now_utc, ttl_sec) do
    case fetch_any(attrs, :expires_at) do
      %DateTime{} = dt ->
        normalize_usec(dt)

      iso when is_binary(iso) ->
        case Validations.parse_utc_datetime(iso) do
          {:ok, %DateTime{} = dt} -> dt
          _ -> normalize_usec(DateTime.add(now_utc, ttl_sec, :second))
        end

      _ ->
        normalize_usec(DateTime.add(now_utc, ttl_sec, :second))
    end
  end

  defp normalize_usec(%DateTime{} = dt) do
    {usec, _} = dt.microsecond
    %{dt | microsecond: {usec, 6}}
  end

  defp run_in_immediate_tx(repo, fun) do
    if repo.in_transaction?() do
      fun.()
    else
      case repo.transaction(
             fn ->
               case fun.() do
                 {:ok, val} -> val
                 {:error, reason} -> repo.rollback(reason)
               end
             end,
             mode: :immediate
           ) do
        {:ok, val} -> {:ok, val}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  defp safe_kick_scheduler(run_id, repo, opts) when is_binary(run_id) do
    should_kick? =
      case Keyword.fetch(opts, :kick_scheduler) do
        {:ok, flag} -> flag == true
        :error -> not sandbox_or_dynamic_repo?(repo)
      end

    if should_kick? and Process.whereis(Scheduler) do
      Scheduler.kick(run_id)
    end

    :ok
  rescue
    _ -> :ok
  end

  defp sandbox_or_dynamic_repo?(repo) do
    pool =
      if function_exported?(repo, :config, 0) do
        Keyword.get(repo.config(), :pool)
      else
        nil
      end

    dynamic? =
      function_exported?(repo, :get_dynamic_repo, 0) and is_pid(repo.get_dynamic_repo())

    pool == Ecto.Adapters.SQL.Sandbox or dynamic?
  end

  defp capture_dynamic_repo(repo) do
    if function_exported?(repo, :get_dynamic_repo, 0) do
      case repo.get_dynamic_repo() do
        pid when is_pid(pid) -> pid
        _ -> nil
      end
    else
      nil
    end
  end

  defp with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  defp with_optional_dynamic_repo(repo, dynamic_pid, fun) do
    prev = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(prev)
    end
  end

  defp maybe_filter_run(query, :all), do: query
  defp maybe_filter_run(query, nil), do: query
  defp maybe_filter_run(query, run_id) when is_binary(run_id), do: where(query, [d], d.run_id == ^run_id)

  defp maybe_filter_status(query, nil), do: query
  defp maybe_filter_status(query, list) when is_list(list), do: where(query, [d], d.status in ^list)
  defp maybe_filter_status(query, status) when is_binary(status), do: where(query, [d], d.status == ^status)

  defp maybe_filter_field(query, _field, nil), do: query
  defp maybe_filter_field(query, field, val), do: where(query, [d], field(d, ^field) == ^val)

  defp maybe_filter_candidate_not(query, nil), do: query

  defp maybe_filter_candidate_not(query, sha) when is_binary(sha),
    do: where(query, [d], d.candidate_commit_sha != ^sha)

  defp maybe_filter_policy_lt(query, nil), do: query

  defp maybe_filter_policy_lt(query, ver) when is_integer(ver),
    do: where(query, [d], d.policy_version < ^ver)

  defp maybe_limit(query, nil), do: query
  defp maybe_limit(query, n) when is_integer(n) and n > 0, do: limit(query, ^n)

  defp maybe_put_resource(map, nil), do: map
  defp maybe_put_resource(map, res), do: Map.put(map, :external_resource, res)

  defp maybe_put_map(map, _key, nil), do: map
  defp maybe_put_map(map, key, val), do: Map.put(map, key, val)

  defp normalize_resource_map(map) when is_map(map), do: map

  defp normalize_resource_map(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  defp normalize_resource_map(_), do: %{}

  defp decode_json_list(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> list
      _ -> []
    end
  end

  defp decode_json_list(_), do: []

  defp decode_json_map(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  defp decode_json_map(_), do: %{}

  defp fetch_any(map, key) when is_map(map) and is_atom(key) do
    case Map.fetch(map, key) do
      {:ok, val} when not is_nil(val) -> val
      _ -> Map.get(map, Atom.to_string(key))
    end
  end

  defp fetch_any(_, _), do: nil

  defp fetch_str(map, key) do
    case fetch_any(map, key) do
      s when is_binary(s) ->
        trimmed = String.trim(s)
        if trimmed == "", do: nil, else: trimmed

      _ ->
        nil
    end
  end

  defp fetch_int(map, key) do
    case fetch_any(map, key) do
      n when is_integer(n) -> n
      _ -> nil
    end
  end

  defp non_blank(s) when is_binary(s) do
    trimmed = String.trim(s)
    if trimmed == "", do: nil, else: trimmed
  end

  defp non_blank(_), do: nil

  defp format_drift_reason(atom) when is_atom(atom), do: Atom.to_string(atom)
  defp format_drift_reason(other), do: inspect(other)
end
