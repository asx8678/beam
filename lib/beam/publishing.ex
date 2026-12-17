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

  import Ecto.Query

  alias Beam.{Auth, Events, Redactor, Repo}
  alias Beam.Git.{CLI, Publisher, Safety}
  alias Beam.Git.Publisher.PRIdentity
  alias Beam.Git.Safety.Decision, as: SafetyDecision
  alias Beam.Sandbox.Policy

  alias Beam.Schemas.{
    EvidenceItem,
    ExternalAction,
    PendingDecision,
    Project,
    Run,
    Task,
    TaskAttempt,
    Validations
  }

  alias Beam.Verification.Runner, as: VerificationRunner

  # ---------------------------------------------------------------------------
  # Publication Gates Evaluation
  # ---------------------------------------------------------------------------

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
  def publish_gates(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    case repo.get(Run, run_id) do
      nil ->
        {:error, :run_not_found}

      %Run{} = run ->
        project = repo.get!(Project, run.project_id)
        {:ok, evaluate_gates(repo, run, project, now_utc, opts)}
    end
  end

  # ---------------------------------------------------------------------------
  # Local Branch Delivery (Safe Default When Remote Push Is Blocked/Unwanted)
  # ---------------------------------------------------------------------------

  @doc """
  Server-authorized, `request_id`-deduplicated delivery of the verified candidate
  commit to a local branch ref (`refs/beam/runs/<run_id>` + local branch
  `refs/heads/<safe_publish_branch_prefix><slug>`) with ZERO remote pushes.
  """
  @spec deliver_local_branch(Auth.Operator.t() | term(), String.t(), map(), keyword()) ::
          {:ok, map()} | {:error, term()}
  def deliver_local_branch(actor, run_id, params \\ %{}, opts \\ [])
      when is_binary(run_id) and is_list(opts) do
    Auth.authorize!(actor, :deliver_local_branch, {:run, run_id})

    params = if is_map(params), do: params, else: %{}
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    cli_opts = Keyword.take(opts, [:git_bin, :timeout_ms, :env])

    scope_key = "run:#{run_id}"
    request_id = fetch_str(params, :request_id) || "local_branch_#{Validations.uuid7()}"
    slug = fetch_str(params, :branch_slug) || fetch_str(params, :run_slug) || "run-#{String.slice(run_id, 0, 8)}"

    payload_digest =
      Events.payload_digest(%{
        command: "deliver_local_branch",
        run_id: run_id,
        branch_slug: slug,
        expected_candidate_sha: fetch_str(params, :candidate_commit_sha)
      })

    # Pre-check gates & receipt inside BEGIN IMMEDIATE
    prep_res =
      run_in_immediate_tx(repo, fn ->
        case Events.check_command_receipt(scope_key, request_id, payload_digest, repo: repo) do
          {:error, :request_id_conflict} ->
            {:error, :request_id_conflict}

          {:replayed, receipt} ->
            {:ok, {:replayed, receipt}}

          :miss ->
            case repo.get(Run, run_id) do
              nil ->
                {:error, :run_not_found}

              %Run{} = run ->
                project = repo.get!(Project, run.project_id)
                gates = evaluate_gates(repo, run, project, now_utc, opts)

                case check_local_delivery_gates(gates, params) do
                  :ok ->
                    {:ok, {:ready, run, project, gates}}

                  {:error, reason} ->
                    record_receipt!(repo, scope_key, request_id, run.id, actor, "deliver_local_branch", payload_digest, "rejected", %{
                      "error" => to_string(reason)
                    })

                    {:ok, {:rejected, reason}}
                end
            end
        end
      end)

    case prep_res do
      {:ok, {:replayed, receipt}} ->
        replay_local_branch_receipt(receipt)

      {:ok, {:rejected, reason}} ->
        {:error, reason}

      {:ok, {:ready, run, project, gates}} ->
        candidate_sha = gates.candidate_commit_sha
        run_ref = run.run_branch || "refs/beam/runs/#{run.id}"
        local_branch = Safety.safe_local_branch(project.safe_publish_branch_prefix, slug)
        mirror_path = Keyword.get(opts, :mirror_path) || project.local_mirror_path

        # Update local mirror ref outside SQLite transaction if mirror exists locally
        ref_update_res =
          if is_binary(mirror_path) and File.exists?(Path.join(mirror_path, "HEAD")) do
            CLI.run_in_repo(
              mirror_path,
              ["update-ref", local_branch, candidate_sha],
              Keyword.merge(cli_opts, bare: true, read_only: false)
            )
          else
            {:ok, ""}
          end

        case ref_update_res do
          {:ok, _} ->
            tx_res =
              run_in_immediate_tx(repo, fn ->
                event =
                  Events.append_event!(
                    run.id,
                    %{
                      event_type: "local_branch_delivered",
                      entity_type: "run",
                      entity_id: run.id,
                      actor: actor.id,
                      occurred_at: now_utc,
                      payload: %{
                        run_branch: run_ref,
                        local_branch: local_branch,
                        candidate_commit_sha: candidate_sha
                      }
                    },
                    repo: repo
                  )

                response_map = %{
                  "run_branch" => run_ref,
                  "local_branch" => local_branch,
                  "candidate_commit_sha" => candidate_sha
                }

                record_receipt!(
                  repo,
                  scope_key,
                  request_id,
                  run.id,
                  actor,
                  "deliver_local_branch",
                  payload_digest,
                  "accepted",
                  response_map
                )

                {:ok,
                 %{
                   run_branch: run_ref,
                   local_branch: local_branch,
                   candidate_commit_sha: candidate_sha,
                   event: event,
                   replayed: false
                 }}
              end)

            case tx_res do
              {:ok, %{event: event} = result} ->
                if broadcast?, do: Events.broadcast_after_commit(event)
                {:ok, result}

              {:error, reason} ->
                {:error, reason}
            end

          {:error, reason} ->
            {:error, {:local_ref_update_failed, reason}}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Idempotent, Safety-Gated Draft PR Publication
  # ---------------------------------------------------------------------------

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
  def publish_draft_pr(actor, run_id, params \\ %{}, opts \\ [])
      when is_binary(run_id) and is_list(opts) do
    Auth.authorize!(actor, :publish_draft_pr, {:run, run_id})

    params = if is_map(params), do: params, else: %{}
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    scope_key = "run:#{run_id}"
    request_id = fetch_str(params, :request_id) || "publish_pr_#{Validations.uuid7()}"

    payload_digest =
      Events.payload_digest(%{
        command: "publish_draft_pr",
        run_id: run_id,
        target_branch: fetch_str(params, :target_branch) || fetch_str(params, :head_branch),
        base_branch: fetch_str(params, :base_branch),
        candidate_commit_sha: fetch_str(params, :candidate_commit_sha),
        draft: Map.get(params, :draft, Map.get(params, "draft", true))
      })

    prep_res =
      run_in_immediate_tx(repo, fn ->
        prepare_draft_pr_tx(repo, actor, run_id, params, scope_key, request_id, payload_digest, now_utc, opts)
      end)

    case prep_res do
      {:ok, {:replayed, receipt}} ->
        replay_draft_pr_receipt(receipt)

      {:ok, {:already_published, ext_action, pr_identity}} ->
        {:ok,
         %{
           pr: pr_identity,
           remote_branch: pr_identity.head_branch,
           external_action: ext_action,
           restored?: true,
           replayed: true
         }}

      {:ok, {:rejected, reason, events}} ->
        if broadcast? and events != [], do: Events.broadcast_after_commit(events)
        {:error, reason}

      {:ok, {:dispatch, run, project, ext_action, task_id, attempt_id}} ->
        execute_and_finalize_draft_pr(
          repo,
          actor.id,
          run,
          project,
          ext_action,
          task_id,
          attempt_id,
          %{scope_key: scope_key, request_id: request_id, payload_digest: payload_digest},
          opts,
          broadcast?
        )

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Executes a claimed `publish` task attempt through the exact same
  `publish_gates/2` + `external_actions` + `find_existing_pr/3` -> `push_branch/3`
  -> `create_draft_pr/3` pipeline.
  """
  @spec publish_task_attempt(String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  def publish_task_attempt(attempt_id, opts \\ []) when is_binary(attempt_id) do
    repo = Keyword.get(opts, :repo, Repo)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      do_publish_task_attempt(repo, attempt_id, opts)
    end)
  end

  defp do_publish_task_attempt(repo, attempt_id, opts) do
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    prep_res =
      run_in_immediate_tx(repo, fn ->
        prepare_publish_attempt_tx(repo, attempt_id, now_utc, opts)
      end)

    case prep_res do
      {:ok, {:already_published, ext_action, pr_identity, task, attempt, event}} ->
        if broadcast? and event, do: Events.broadcast_after_commit(event)

        {:ok,
         %{
           pr: pr_identity,
           remote_branch: pr_identity.head_branch,
           external_action: ext_action,
           task: task,
           attempt: attempt,
           restored?: true,
           event: event
         }}

      {:ok, {:rejected, reason, events}} ->
        if broadcast? and events != [], do: Events.broadcast_after_commit(events)
        {:error, reason}

      {:ok, {:dispatch, run, project, ext_action, task_id, attempt_id_val}} ->
        execute_and_finalize_draft_pr(
          repo,
          "publisher",
          run,
          project,
          ext_action,
          task_id,
          attempt_id_val,
          nil,
          opts,
          broadcast?
        )

      {:error, reason} ->
        {:error, reason}
    end
  end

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
  def reconcile_external_publish_action(%ExternalAction{} = ext_action, opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    publisher_opts = extract_publisher_opts(opts)

    params = decode_json_map(ext_action.target_params_json)
    run = repo.get!(Run, ext_action.run_id)
    project = repo.get!(Project, run.project_id)

    repo_ref = params["repo"] || project.repo_url
    head_branch = params["head_branch"] || params["target_branch"]
    base_branch = params["base_branch"] || project.default_branch
    head_sha = ext_action.candidate_commit_sha || params["head_sha"]

    criteria = %{
      idempotency_key: ext_action.idempotency_key,
      head_branch: head_branch,
      head_sha: head_sha,
      base_branch: base_branch
    }

    # Strictly OUTSIDE any DB transaction
    case Publisher.find_existing_pr(repo_ref, criteria, publisher_opts) do
      {:ok, %PRIdentity{} = pr} ->
        finalize_confirmed_pr(
          repo,
          "reconciler",
          run,
          ext_action,
          ext_action.task_id,
          ext_action.attempt_id,
          pr,
          true,
          true,
          nil,
          now_utc,
          broadcast?
        )

      {:ok, :not_found} ->
        now_iso = Validations.iso8601_usec(now_utc)

        tx_res =
          run_in_immediate_tx(repo, fn ->
            repo.query!(
              """
              UPDATE external_actions
              SET status = 'aborted',
                  error_summary = 'publish_not_confirmed_on_provider',
                  reconciled_at = ?1,
                  updated_at = ?1
              WHERE id = ?2
              """,
              [now_iso, ext_action.id]
            )

            if ext_action.attempt_id do
              release_git_slot_for_attempt_in_tx!(repo, ext_action.attempt_id)

              repo.query!(
                """
                UPDATE task_attempts
                SET outcome_status = 'failed',
                    reconciliation_status = 'reconciled_clean',
                    error_code = 'publish_not_confirmed',
                    finished_at = COALESCE(finished_at, ?1)
                WHERE id = ?2 AND outcome_status IN ('in_progress', 'needs_reconciliation')
                """,
                [now_iso, ext_action.attempt_id]
              )
            end

            if ext_action.task_id do
              repo.query!(
                """
                UPDATE tasks
                SET status = CASE WHEN attempt_count < max_attempts THEN 'ready' ELSE 'failed' END,
                    active_attempt_id = NULL,
                    updated_at = ?1
                WHERE id = ?2 AND status IN ('claimed', 'running')
                """,
                [now_iso, ext_action.task_id]
              )
            end

            event =
              Events.append_event!(
                run.id,
                %{
                  event_type: "draft_pr_reconcile_not_found",
                  entity_type: "external_action",
                  entity_id: ext_action.id,
                  actor: "reconciler",
                  occurred_at: now_utc,
                  payload: %{
                    external_action_id: ext_action.id,
                    idempotency_key: ext_action.idempotency_key,
                    candidate_commit_sha: head_sha
                  }
                },
                repo: repo
              )

            {:ok, %{status: :not_found_aborted, external_action: repo.get!(ExternalAction, ext_action.id), event: event}}
          end)

        case tx_res do
          {:ok, %{event: event} = res} ->
            if broadcast?, do: Events.broadcast_after_commit(event)
            {:ok, res}

          {:error, reason} ->
            {:error, reason}
        end

      {:error, reason} ->
        # Leave in uncertain_needs_reconcile so a later reconcile can retry safely without duplicates
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Gate Evaluation Internals
  # ---------------------------------------------------------------------------

  defp evaluate_gates(repo, run, project, now_utc, opts) do
    candidate_sha = run.candidate_commit_sha
    writable? = run.read_only_mode == false
    has_candidate? = is_binary(candidate_sha) and candidate_sha != ""

    {checks_valid?, valid_evidence_ids, check_blockers} =
      if has_candidate? do
        evaluate_verification_checks(repo, run, project, candidate_sha, now_utc)
      else
        {false, [], [:no_candidate_commit]}
      end

    critical_required? = run.opus_final_review_required == true or run.risk_category == "critical"

    critical_satisfied? =
      if critical_required? do
        has_candidate? and
          (run.opus_final_review_candidate_sha == candidate_sha or
             run.human_critical_review_candidate_sha == candidate_sha)
      else
        true
      end

    default_branch_name =
      "#{project.safe_publish_branch_prefix || "beam/"}run-#{String.slice(run.id, 0, 8)}"

    target_branch =
      Keyword.get(opts, :target_branch) ||
        Keyword.get(opts, :head_branch) ||
        default_branch_name

    draft? = Keyword.get(opts, :draft, true)

    {safety_allowed?, %SafetyDecision{} = safety_decision} =
      case Safety.evaluate(project, %{
             read_only_mode: run.read_only_mode,
             target_branch: target_branch,
             run_id: run.id,
             draft: draft?
           }) do
        {:ok, decision} -> {true, decision}
        {:error, _code, decision} -> {false, decision}
      end

    blockers =
      []
      |> maybe_append(not writable?, :read_only_mode)
      |> maybe_append(not has_candidate?, :no_candidate_commit)
      |> Kernel.++(if(has_candidate?, do: check_blockers, else: []))
      |> maybe_append(not critical_satisfied?, :critical_review_required)
      |> maybe_append(not safety_allowed?, safety_decision.blocker_code || :safety_blocked)
      |> Enum.uniq()

    can_deliver_local? = writable? and has_candidate? and checks_valid? and critical_satisfied?
    can_publish_pr? = can_deliver_local? and safety_allowed?

    %{
      run_id: run.id,
      candidate_commit_sha: candidate_sha,
      read_only_mode: run.read_only_mode,
      writable?: writable?,
      has_candidate?: has_candidate?,
      checks_valid?: checks_valid?,
      valid_evidence_ids: valid_evidence_ids,
      critical_review_required?: critical_required?,
      critical_review_satisfied?: critical_satisfied?,
      safety_allowed?: safety_allowed?,
      safety_decision: safety_decision,
      delivery_mode: safety_decision.delivery_mode,
      target_branch: target_branch,
      can_deliver_local_branch?: can_deliver_local?,
      can_publish_draft_pr?: can_publish_pr?,
      blockers: blockers
    }
  end

  defp evaluate_verification_checks(repo, run, project, candidate_sha, now_utc) do
    all_verify_evidence =
      EvidenceItem
      |> where([e], e.run_id == ^run.id and e.evidence_kind == "verification_check")
      |> order_by([e], desc: e.created_at)
      |> repo.all()

    candidate_evidence = Enum.filter(all_verify_evidence, &(&1.commit_sha == candidate_sha))

    applicable_passing =
      Enum.filter(candidate_evidence, fn ev ->
        ev.applicability_status == "valid" and
          ev.assertions_passed == true and
          VerificationRunner.evidence_applicability(ev, project,
            run: run,
            commit_sha: candidate_sha,
            now_utc: now_utc
          ) == :applicable
      end)

    verify_tasks =
      Task
      |> where([t], t.run_id == ^run.id and t.kind == "verify" and t.status not in ["superseded", "cancelled"])
      |> repo.all()

    passing_task_ids = MapSet.new(applicable_passing, & &1.task_id)

    missing_verify_tasks? =
      Enum.any?(verify_tasks, fn vt ->
        not MapSet.member?(passing_task_ids, vt.id)
      end)

    reproducer_satisfied? =
      if is_binary(run.frozen_reproducer_digest) do
        Enum.any?(applicable_passing, &(&1.frozen_reproducer_digest == run.frozen_reproducer_digest))
      else
        true
      end

    has_any_passing? = applicable_passing != []

    blockers =
      []
      |> maybe_append(not has_any_passing?, :missing_valid_verification_checks)
      |> maybe_append(missing_verify_tasks?, :required_verify_tasks_incomplete)
      |> maybe_append(not reproducer_satisfied?, :frozen_reproducer_not_verified_on_candidate)

    valid? = blockers == []
    {valid?, Enum.map(applicable_passing, & &1.id), blockers}
  end

  defp check_local_delivery_gates(gates, params) do
    expected_sha = fetch_str(params, :candidate_commit_sha)

    cond do
      not gates.writable? ->
        {:error, :read_only_review_run}

      not gates.has_candidate? ->
        {:error, :no_candidate_commit}

      is_binary(expected_sha) and expected_sha != gates.candidate_commit_sha ->
        {:error, :candidate_commit_mismatch}

      not gates.checks_valid? ->
        {:error, :verification_checks_not_valid}

      not gates.critical_review_satisfied? ->
        {:error, :critical_review_required}

      true ->
        :ok
    end
  end

  # ---------------------------------------------------------------------------
  # Draft PR Transaction Preparation & Execution
  # ---------------------------------------------------------------------------

  defp prepare_draft_pr_tx(repo, actor, run_id, params, scope_key, request_id, payload_digest, now_utc, opts) do
    case Events.check_command_receipt(scope_key, request_id, payload_digest, repo: repo) do
      {:error, :request_id_conflict} ->
        {:error, :request_id_conflict}

      {:replayed, receipt} ->
        {:ok, {:replayed, receipt}}

      :miss ->
        case repo.get(Run, run_id) do
          nil ->
            {:error, :run_not_found}

          %Run{} = run ->
            project = repo.get!(Project, run.project_id)
            target_branch = resolve_target_branch(project, run, params)
            base_branch = fetch_str(params, :base_branch) || project.default_branch
            draft? = Map.get(params, :draft, Map.get(params, "draft", true))

            gate_opts = Keyword.merge(opts, target_branch: target_branch, draft: draft?)
            gates = evaluate_gates(repo, run, project, now_utc, gate_opts)
            expected_sha = fetch_str(params, :candidate_commit_sha)

            cond do
              not gates.writable? ->
                record_receipt!(repo, scope_key, request_id, run.id, actor, "publish_draft_pr", payload_digest, "rejected", %{
                  "error" => "read_only_review_run"
                })

                {:ok, {:rejected, :read_only_review_run, []}}

              not gates.has_candidate? ->
                record_receipt!(repo, scope_key, request_id, run.id, actor, "publish_draft_pr", payload_digest, "rejected", %{
                  "error" => "no_candidate_commit"
                })

                {:ok, {:rejected, :no_candidate_commit, []}}

              is_binary(expected_sha) and expected_sha != gates.candidate_commit_sha ->
                record_receipt!(repo, scope_key, request_id, run.id, actor, "publish_draft_pr", payload_digest, "rejected", %{
                  "error" => "candidate_commit_mismatch"
                })

                {:ok, {:rejected, :candidate_commit_mismatch, []}}

              not gates.checks_valid? ->
                record_receipt!(repo, scope_key, request_id, run.id, actor, "publish_draft_pr", payload_digest, "rejected", %{
                  "error" => "verification_checks_not_valid"
                })

                {:ok, {:rejected, :verification_checks_not_valid, []}}

              not gates.critical_review_satisfied? ->
                record_receipt!(repo, scope_key, request_id, run.id, actor, "publish_draft_pr", payload_digest, "rejected", %{
                  "error" => "critical_review_required"
                })

                {:ok, {:rejected, :critical_review_required, []}}

              not gates.safety_allowed? ->
                safety = gates.safety_decision

                event =
                  Events.append_event!(
                    run.id,
                    %{
                      event_type: "publish_blocked_safety",
                      entity_type: "run",
                      entity_id: run.id,
                      actor: actor.id,
                      occurred_at: now_utc,
                      payload: %{
                        blocker_code: to_string(safety.blocker_code),
                        delivery_mode: Atom.to_string(safety.delivery_mode),
                        local_branch: safety.local_branch,
                        target_branch: safety.target_branch,
                        message: safety.message
                      }
                    },
                    repo: repo
                  )

                record_receipt!(repo, scope_key, request_id, run.id, actor, "publish_draft_pr", payload_digest, "rejected", %{
                  "error" => "local_branch_only",
                  "blocker_code" => to_string(safety.blocker_code),
                  "local_branch" => safety.local_branch
                })

                {:ok, {:rejected, {:local_branch_only, safety}, [event]}}

              true ->
                candidate_sha = gates.candidate_commit_sha
                target_repo = fetch_str(params, :target_repo) || project.repo_url
                idem_key = Publisher.idempotency_key(run.id, candidate_sha, target_repo, base_branch, "draft_pr")
                task_id = fetch_str(params, :task_id)
                attempt_id = fetch_str(params, :attempt_id)

                case repo.get_by(ExternalAction, idempotency_key: idem_key) do
                  %ExternalAction{status: "succeeded"} = existing ->
                    pr_identity = pr_identity_from_external_action(existing)

                    record_receipt!(repo, scope_key, request_id, run.id, actor, "publish_draft_pr", payload_digest, "accepted", %{
                      "pr_url" => pr_identity.url,
                      "pr_number" => pr_identity.number,
                      "pr_id" => pr_identity.id,
                      "head_branch" => pr_identity.head_branch,
                      "head_sha" => pr_identity.head_sha,
                      "external_action_id" => existing.id
                    })

                    {:ok, {:already_published, existing, pr_identity}}

                  %ExternalAction{} = existing ->
                    now_iso = Validations.iso8601_usec(now_utc)

                    repo.query!(
                      """
                      UPDATE external_actions
                      SET status = 'in_flight',
                          dispatched_at = COALESCE(dispatched_at, ?1),
                          updated_at = ?1
                      WHERE id = ?2
                      """,
                      [now_iso, existing.id]
                    )

                    {:ok, {:dispatch, run, project, repo.get!(ExternalAction, existing.id), task_id || existing.task_id, attempt_id || existing.attempt_id}}

                  nil ->
                    decision =
                      ensure_publish_decision!(
                        repo,
                        run,
                        project,
                        actor.id,
                        request_id,
                        candidate_sha,
                        target_branch,
                        base_branch,
                        task_id,
                        attempt_id,
                        fetch_str(params, :pending_decision_id),
                        now_utc
                      )

                    target_params = %{
                      "repo" => target_repo,
                      "head_branch" => target_branch,
                      "base_branch" => base_branch,
                      "head_sha" => candidate_sha,
                      "title" => fetch_str(params, :title) || "Beam: #{String.slice(run.goal, 0, 72)}",
                      "body" => fetch_str(params, :body) || default_pr_body(run, candidate_sha),
                      "draft" => true
                    }

                    ext_cs =
                      ExternalAction.changeset(%ExternalAction{}, %{
                        id: Validations.uuid7(),
                        run_id: run.id,
                        task_id: task_id,
                        attempt_id: attempt_id,
                        pending_decision_id: decision.id,
                        action_kind: "git_create_pr",
                        idempotency_key: idem_key,
                        candidate_commit_sha: candidate_sha,
                        target_params_json: target_params,
                        status: "in_flight",
                        dispatched_at: now_utc
                      })

                    case repo.insert(ext_cs) do
                      {:ok, %ExternalAction{} = ext_action} ->
                        now_iso = Validations.iso8601_usec(now_utc)

                        repo.query!(
                          "UPDATE pending_decisions SET consumed_external_action_id = ?1, updated_at = ?2 WHERE id = ?3",
                          [ext_action.id, now_iso, decision.id]
                        )

                        {:ok, {:dispatch, run, project, ext_action, task_id, attempt_id}}

                      {:error, reason} ->
                        {:error, reason}
                    end
                end
            end
        end
    end
  end

  defp prepare_publish_attempt_tx(repo, attempt_id, now_utc, opts) do
    with %TaskAttempt{} = attempt <- repo.get(TaskAttempt, attempt_id),
         %Task{} = task <- repo.get(Task, attempt.task_id),
         %Run{} = run <- repo.get(Run, attempt.run_id),
         %Project{} = project <- repo.get(Project, run.project_id) do
      now_iso = Validations.iso8601_usec(now_utc)

      cond do
        task.kind != "publish" ->
          {:error, :not_a_publish_task}

        not is_nil(attempt.superseded_at) or attempt.outcome_status in ["superseded", "late_ignored"] ->
          {:error, :attempt_superseded}

        true ->
          perms = decode_json_map(task.permissions_json)
          target_branch = resolve_target_branch(project, run, perms)
          base_branch = fetch_str(perms, :base_branch) || project.default_branch
          gate_opts = Keyword.merge(opts, target_branch: target_branch, draft: true)
          gates = evaluate_gates(repo, run, project, now_utc, gate_opts)

          consumed_decision =
            PendingDecision
            |> where(
              [d],
              d.run_id == ^run.id and
                d.task_id == ^task.id and
                d.decision_kind == "git_publish_pr" and
                d.status == "approved_consumed" and
                d.candidate_commit_sha == ^gates.candidate_commit_sha
            )
            |> order_by([d], desc: d.decided_at)
            |> limit(1)
            |> repo.one()

          cond do
            not gates.writable? ->
              fail_publish_attempt!(repo, task, attempt, "read_only_review_run", now_iso)
              {:ok, {:rejected, :read_only_review_run, []}}

            not gates.has_candidate? ->
              fail_publish_attempt!(repo, task, attempt, "no_candidate_commit", now_iso)
              {:ok, {:rejected, :no_candidate_commit, []}}

            not gates.checks_valid? ->
              fail_publish_attempt!(repo, task, attempt, "verification_checks_not_valid", now_iso)
              {:ok, {:rejected, :verification_checks_not_valid, []}}

            not gates.critical_review_satisfied? ->
              fail_publish_attempt!(repo, task, attempt, "critical_review_required", now_iso)
              {:ok, {:rejected, :critical_review_required, []}}

            not gates.safety_allowed? ->
              fail_publish_attempt!(repo, task, attempt, to_string(gates.safety_decision.blocker_code), now_iso)

              event =
                Events.append_event!(
                  run.id,
                  %{
                    event_type: "publish_blocked_safety",
                    entity_type: "task",
                    entity_id: task.id,
                    actor: "publisher",
                    occurred_at: now_utc,
                    payload: %{
                      task_id: task.id,
                      blocker_code: to_string(gates.safety_decision.blocker_code),
                      local_branch: gates.safety_decision.local_branch
                    }
                  },
                  repo: repo
                )

              {:ok, {:rejected, {:local_branch_only, gates.safety_decision}, [event]}}

            is_nil(consumed_decision) ->
              fail_publish_attempt!(repo, task, attempt, "missing_publish_approval", now_iso)
              {:ok, {:rejected, :missing_publish_approval, []}}

            true ->
              candidate_sha = gates.candidate_commit_sha
              target_repo = fetch_str(perms, :target_repo) || project.repo_url
              idem_key = Publisher.idempotency_key(run.id, candidate_sha, target_repo, base_branch, "draft_pr")

              case repo.get_by(ExternalAction, idempotency_key: idem_key) do
                %ExternalAction{status: "succeeded"} = existing ->
                  pr = pr_identity_from_external_action(existing)
                  complete_publish_task_in_tx!(repo, task.id, attempt.id, candidate_sha, now_iso)

                  event =
                    Events.append_event!(
                      run.id,
                      %{
                        event_type: "draft_pr_published",
                        entity_type: "external_action",
                        entity_id: existing.id,
                        actor: "publisher",
                        occurred_at: now_utc,
                        payload: %{
                          pr_number: pr.number,
                          pr_id: pr.id,
                          pr_url: pr.url,
                          head_branch: pr.head_branch,
                          candidate_commit_sha: candidate_sha,
                          restored: true
                        }
                      },
                      repo: repo
                    )

                  {:ok,
                   {:already_published, existing, pr, repo.get!(Task, task.id),
                    repo.get!(TaskAttempt, attempt.id), event}}

                %ExternalAction{} = existing ->
                  repo.query!(
                    """
                    UPDATE external_actions
                    SET status = 'in_flight',
                        task_id = COALESCE(task_id, ?1),
                        attempt_id = COALESCE(attempt_id, ?2),
                        dispatched_at = COALESCE(dispatched_at, ?3),
                        updated_at = ?3
                    WHERE id = ?4
                    """,
                    [task.id, attempt.id, now_iso, existing.id]
                  )

                  {:ok, {:dispatch, run, project, repo.get!(ExternalAction, existing.id), task.id, attempt.id}}

                nil ->
                  target_params = %{
                    "repo" => target_repo,
                    "head_branch" => target_branch,
                    "base_branch" => base_branch,
                    "head_sha" => candidate_sha,
                    "title" => fetch_str(perms, :title) || "Beam: #{String.slice(run.goal, 0, 72)}",
                    "body" => fetch_str(perms, :body) || default_pr_body(run, candidate_sha),
                    "draft" => true
                  }

                  ext_cs =
                    ExternalAction.changeset(%ExternalAction{}, %{
                      id: Validations.uuid7(),
                      run_id: run.id,
                      task_id: task.id,
                      attempt_id: attempt.id,
                      pending_decision_id: consumed_decision.id,
                      action_kind: "git_create_pr",
                      idempotency_key: idem_key,
                      candidate_commit_sha: candidate_sha,
                      target_params_json: target_params,
                      status: "in_flight",
                      dispatched_at: now_utc
                    })

                  case repo.insert(ext_cs) do
                    {:ok, %ExternalAction{} = ext_action} ->
                      repo.query!(
                        "UPDATE pending_decisions SET consumed_external_action_id = ?1, updated_at = ?2 WHERE id = ?3",
                        [ext_action.id, now_iso, consumed_decision.id]
                      )

                      {:ok, {:dispatch, run, project, ext_action, task.id, attempt.id}}

                    {:error, reason} ->
                      {:error, reason}
                  end
              end
          end
      end
    else
      nil -> {:error, :attempt_not_found}
    end
  end

  # ---------------------------------------------------------------------------
  # Provider I/O (Outside Transaction) & Final Confirmation Commit
  # ---------------------------------------------------------------------------

  defp execute_and_finalize_draft_pr(
         repo,
         actor_id,
         run,
         project,
         ext_action,
         task_id,
         attempt_id,
         receipt_ctx,
         opts,
         broadcast?
       ) do
    publisher_opts = extract_publisher_opts(opts)
    target = decode_json_map(ext_action.target_params_json)
    repo_ref = target["repo"] || project.repo_url
    head_branch = target["head_branch"]
    base_branch = target["base_branch"] || project.default_branch
    head_sha = ext_action.candidate_commit_sha || target["head_sha"]
    idem_key = ext_action.idempotency_key
    title = target["title"] || "Beam Draft PR"
    body = Publisher.embed_idempotency_trailer(target["body"] || "", idem_key)

    criteria = %{
      idempotency_key: idem_key,
      head_branch: head_branch,
      head_sha: head_sha,
      base_branch: base_branch
    }

    # Strictly OUTSIDE any SQLite transaction: ALWAYS find_existing_pr FIRST!
    provider_res =
      case Publisher.find_existing_pr(repo_ref, criteria, publisher_opts) do
        {:ok, %PRIdentity{} = existing_pr} ->
          {:ok, {:restored, existing_pr}}

        {:ok, :not_found} ->
          with {:ok, _push_info} <-
                 Publisher.push_branch(
                   repo_ref,
                   %{
                     remote_branch: head_branch,
                     head_branch: head_branch,
                     head_sha: head_sha,
                     run_branch: run.run_branch
                   },
                   publisher_opts
                 ),
               {:ok, %PRIdentity{} = created_pr} <-
                 Publisher.create_draft_pr(
                   repo_ref,
                   %{
                     head_branch: head_branch,
                     head_sha: head_sha,
                     base_branch: base_branch,
                     title: title,
                     body: body,
                     idempotency_key: idem_key,
                     draft: true
                   },
                   publisher_opts
                 ) do
            {:ok, {:created, created_pr}}
          end

        {:error, reason} ->
          {:error, reason}
      end

    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    case provider_res do
      {:ok, {mode, %PRIdentity{} = pr}} ->
        finalize_confirmed_pr(
          repo,
          actor_id,
          run,
          ext_action,
          task_id,
          attempt_id,
          pr,
          mode == :restored,
          false,
          receipt_ctx,
          now_utc,
          broadcast?
        )

      {:error, reason} ->
        mark_publish_error(repo, actor_id, run, ext_action, task_id, attempt_id, reason, receipt_ctx, now_utc, broadcast?)
    end
  end

  defp finalize_confirmed_pr(
         repo,
         actor_id,
         run,
         ext_action,
         task_id,
         attempt_id,
         %PRIdentity{} = pr,
         restored?,
         reconciled?,
         receipt_ctx,
         now_utc,
         broadcast?
       ) do
    now_iso = Validations.iso8601_usec(now_utc)
    reconciled_iso = if reconciled?, do: now_iso, else: nil

    updated_params =
      ext_action.target_params_json
      |> decode_json_map()
      |> Map.merge(%{
        "pr_id" => pr.id,
        "pr_number" => pr.number,
        "pr_url" => pr.url,
        "remote_branch" => pr.head_branch,
        "head_branch" => pr.head_branch,
        "head_sha" => pr.head_sha,
        "base_branch" => pr.base_branch,
        "draft" => pr.draft,
        "status" => to_string(pr.status || "open")
      })

    tx_res =
      run_in_immediate_tx(repo, fn ->
        repo.query!(
          """
          UPDATE external_actions
          SET status = 'succeeded',
              external_ref = ?1,
              target_params_json = ?2,
              completed_at = ?3,
              reconciled_at = COALESCE(?4, reconciled_at),
              updated_at = ?3
          WHERE id = ?5
          """,
          [pr.url, Jason.encode!(updated_params), now_iso, reconciled_iso, ext_action.id]
        )

        if task_id || attempt_id do
          complete_publish_task_in_tx!(repo, task_id, attempt_id, pr.head_sha || ext_action.candidate_commit_sha, now_iso)
        end

        event_type = if reconciled?, do: "draft_pr_reconciled", else: "draft_pr_published"

        event =
          Events.append_event!(
            run.id,
            %{
              event_type: event_type,
              entity_type: "external_action",
              entity_id: ext_action.id,
              actor: actor_id,
              occurred_at: now_utc,
              payload: %{
                external_action_id: ext_action.id,
                pr_id: pr.id,
                pr_number: pr.number,
                pr_url: pr.url,
                remote_branch: pr.head_branch,
                candidate_commit_sha: pr.head_sha || ext_action.candidate_commit_sha,
                restored: restored?,
                reconciled: reconciled?
              }
            },
            repo: repo
          )

        if receipt_ctx do
          record_receipt!(
            repo,
            receipt_ctx.scope_key,
            receipt_ctx.request_id,
            run.id,
            %{id: actor_id},
            "publish_draft_pr",
            receipt_ctx.payload_digest,
            "accepted",
            %{
              "pr_id" => pr.id,
              "pr_number" => pr.number,
              "pr_url" => pr.url,
              "head_branch" => pr.head_branch,
              "head_sha" => pr.head_sha,
              "base_branch" => pr.base_branch,
              "external_action_id" => ext_action.id
            }
          )
        end

        {:ok,
         %{
           pr: pr,
           remote_branch: pr.head_branch,
           external_action: repo.get!(ExternalAction, ext_action.id),
           restored?: restored?,
           reconciled?: reconciled?,
           event: event,
           replayed: false
         }}
      end)

    case tx_res do
      {:ok, %{event: event} = result} ->
        if broadcast? and event, do: Events.broadcast_after_commit(event)
        {:ok, result}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp mark_publish_error(repo, actor_id, run, ext_action, task_id, attempt_id, reason, receipt_ctx, now_utc, broadcast?) do
    now_iso = Validations.iso8601_usec(now_utc)
    summary = reason |> inspect() |> Redactor.redact()
    uncertain? = reason == :provider_timeout
    next_status = if uncertain?, do: "uncertain_needs_reconcile", else: "failed"

    tx_res =
      run_in_immediate_tx(repo, fn ->
        repo.query!(
          """
          UPDATE external_actions
          SET status = ?1,
              error_summary = ?2,
              completed_at = CASE WHEN ?1 = 'failed' THEN ?3 ELSE completed_at END,
              updated_at = ?3
          WHERE id = ?4
          """,
          [next_status, summary, now_iso, ext_action.id]
        )

        if attempt_id do
          release_git_slot_for_attempt_in_tx!(repo, attempt_id)

          repo.query!(
            """
            UPDATE task_attempts
            SET outcome_status = ?1,
                error_code = 'publish_provider_error',
                error_summary = ?2,
                finished_at = ?3
            WHERE id = ?4 AND outcome_status = 'in_progress'
            """,
            [if(uncertain?, do: "needs_reconciliation", else: "failed"), summary, now_iso, attempt_id]
          )
        end

        if task_id do
          repo.query!(
            """
            UPDATE tasks
            SET status = ?1,
                active_attempt_id = NULL,
                updated_at = ?2
            WHERE id = ?3
            """,
            [if(uncertain?, do: "blocked", else: "failed"), now_iso, task_id]
          )
        end

        if receipt_ctx do
          record_receipt!(
            repo,
            receipt_ctx.scope_key,
            receipt_ctx.request_id,
            run.id,
            %{id: actor_id},
            "publish_draft_pr",
            receipt_ctx.payload_digest,
            "rejected",
            %{"error" => summary}
          )
        end

        event =
          Events.append_event!(
            run.id,
            %{
              event_type: "draft_pr_publish_failed",
              entity_type: "external_action",
              entity_id: ext_action.id,
              actor: actor_id,
              occurred_at: now_utc,
              payload: %{
                external_action_id: ext_action.id,
                status: next_status,
                error: summary
              }
            },
            repo: repo
          )

        {:ok, event}
      end)

    case tx_res do
      {:ok, event} when broadcast? -> Events.broadcast_after_commit(event)
      _ -> :ok
    end

    {:error, reason}
  end

  # ---------------------------------------------------------------------------
  # Internal Helpers
  # ---------------------------------------------------------------------------

  defp ensure_publish_decision!(
         repo,
         run,
         project,
         actor_id,
         request_id,
         candidate_sha,
         target_branch,
         base_branch,
         task_id,
         attempt_id,
         pending_decision_id,
         now_utc
       ) do
    existing =
      if is_binary(pending_decision_id) do
        case repo.get(PendingDecision, pending_decision_id) do
          %PendingDecision{
            run_id: run_id,
            decision_kind: "git_publish_pr",
            status: "approved_consumed",
            candidate_commit_sha: ^candidate_sha
          } = d
          when run_id == run.id ->
            d

          _ ->
            repo.rollback(:invalid_publish_decision)
        end
      else
        nil
      end

    case existing do
      %PendingDecision{} = found ->
        found

      nil ->
        inputs_digest = Policy.compute_inputs_digest(decode_json_list(run.data_sources_json))

        resource = %{
          "repo" => project.repo_url,
          "target_branch" => target_branch,
          "base_branch" => base_branch,
          "candidate_commit_sha" => candidate_sha,
          "draft" => true
        }

        binding_digest =
          Policy.compute_request_binding_digest(%{
            run_id: run.id,
            task_id: task_id,
            attempt_id: attempt_id,
            check_name: nil,
            base_commit_sha: run.base_commit_sha,
            candidate_commit_sha: candidate_sha,
            target_revision_sha: nil,
            inputs_digest: inputs_digest,
            policy_version: project.policy_version,
            runner_profile: Policy.default_profile(),
            action_type: "git_create_pr",
            resource_canonical: resource
          })

        short_sha = String.slice(candidate_sha, 0, 7)

        cs =
          PendingDecision.changeset(%PendingDecision{}, %{
            id: Validations.uuid7(),
            run_id: run.id,
            task_id: task_id,
            attempt_id: attempt_id,
            decision_kind: "git_publish_pr",
            policy_outcome: "approval_needed",
            policy_version: project.policy_version,
            base_commit_sha: run.base_commit_sha,
            candidate_commit_sha: candidate_sha,
            inputs_digest: inputs_digest,
            request_binding_digest: binding_digest,
            action_type: "git_create_pr",
            resource_canonical: resource,
            exact_operation:
              "Push verified candidate `#{short_sha}` (#{candidate_sha}) to `#{target_branch}` and open one Draft PR against `#{base_branch}`.",
            what_leaves_machine:
              "Verified candidate commits on `#{target_branch}` are pushed to configured Git remote after passing Git.Safety checks.",
            what_test_receives: "One Draft Pull Request bound by deterministic idempotency key.",
            agent_rationale: "Operator-authorized Draft PR publication.",
            status: "approved_consumed",
            expires_at: DateTime.add(now_utc, 300, :second),
            decided_by: actor_id,
            decided_at: now_utc,
            decision_request_id: request_id
          })

        repo.insert!(cs)
    end
  end

  defp complete_publish_task_in_tx!(repo, task_id, attempt_id, candidate_sha, now_iso) do
    if attempt_id do
      release_git_slot_for_attempt_in_tx!(repo, attempt_id)

      repo.query!(
        """
        UPDATE task_attempts
        SET process_status = 'exited_ok',
            outcome_status = 'completed_valid',
            result_commit_sha = ?1,
            reconciliation_status = CASE WHEN reconciliation_status = 'pending' THEN 'reconciled_clean' ELSE reconciliation_status END,
            finished_at = COALESCE(finished_at, ?2)
        WHERE id = ?3
        """,
        [candidate_sha, now_iso, attempt_id]
      )
    end

    if task_id do
      repo.query!(
        """
        UPDATE tasks
        SET status = 'completed',
            finding_status = 'accepted_confirmed',
            active_attempt_id = NULL,
            updated_at = ?1
        WHERE id = ?2
        """,
        [now_iso, task_id]
      )
    end

    :ok
  end

  defp fail_publish_attempt!(repo, task, attempt, error_code, now_iso) do
    release_git_slot_for_attempt_in_tx!(repo, attempt.id)

    repo.query!(
      """
      UPDATE task_attempts
      SET outcome_status = 'failed',
          error_code = ?1,
          finished_at = ?2
      WHERE id = ?3
      """,
      [error_code, now_iso, attempt.id]
    )

    repo.query!(
      """
      UPDATE tasks
      SET status = 'blocked',
          finding_status = 'unverified',
          active_attempt_id = NULL,
          updated_at = ?1
      WHERE id = ?2
      """,
      [now_iso, task.id]
    )

    :ok
  end

  defp release_git_slot_for_attempt_in_tx!(repo, attempt_id) do
    repo.query!(
      """
      UPDATE resource_locks
      SET owner_run_id = NULL,
          owner_task_id = NULL,
          owner_attempt_id = NULL,
          owner_token = NULL,
          acquired_at = NULL,
          lease_expires_at = NULL
      WHERE lock_name = 'git_integration_slot' AND owner_attempt_id = ?1
      """,
      [attempt_id]
    )

    :ok
  end

  defp pr_identity_from_external_action(%ExternalAction{} = ea) do
    params = decode_json_map(ea.target_params_json)

    %PRIdentity{
      id: params["pr_id"],
      number: params["pr_number"],
      url: ea.external_ref || params["pr_url"],
      repo: params["repo"],
      head_branch: params["remote_branch"] || params["head_branch"],
      head_sha: params["head_sha"] || ea.candidate_commit_sha,
      base_branch: params["base_branch"],
      title: params["title"],
      body: params["body"],
      idempotency_key: ea.idempotency_key,
      draft: params["draft"] != false,
      status: params["status"] || "open"
    }
  end

  defp replay_local_branch_receipt(receipt) do
    decoded =
      case Events.decode_receipt_response(receipt) do
        {:ok, map} when is_map(map) -> map
        _ -> %{}
      end

    if receipt.outcome == "accepted" do
      {:ok,
       %{
         run_branch: decoded["run_branch"],
         local_branch: decoded["local_branch"],
         candidate_commit_sha: decoded["candidate_commit_sha"],
         replayed: true
       }}
    else
      {:error, decode_publish_error(decoded)}
    end
  end

  defp replay_draft_pr_receipt(receipt) do
    decoded =
      case Events.decode_receipt_response(receipt) do
        {:ok, map} when is_map(map) -> map
        _ -> %{}
      end

    if receipt.outcome == "accepted" do
      pr = %PRIdentity{
        id: decoded["pr_id"],
        number: decoded["pr_number"],
        url: decoded["pr_url"],
        head_branch: decoded["head_branch"],
        head_sha: decoded["head_sha"],
        base_branch: decoded["base_branch"],
        draft: true,
        status: "open"
      }

      {:ok, %{pr: pr, remote_branch: pr.head_branch, restored?: true, replayed: true}}
    else
      {:error, decode_publish_error(decoded)}
    end
  end

  defp decode_publish_error(%{"error" => "read_only_review_run"}), do: :read_only_review_run
  defp decode_publish_error(%{"error" => "no_candidate_commit"}), do: :no_candidate_commit
  defp decode_publish_error(%{"error" => "candidate_commit_mismatch"}), do: :candidate_commit_mismatch
  defp decode_publish_error(%{"error" => "verification_checks_not_valid"}), do: :verification_checks_not_valid
  defp decode_publish_error(%{"error" => "critical_review_required"}), do: :critical_review_required

  defp decode_publish_error(%{"error" => "local_branch_only", "blocker_code" => code, "local_branch" => branch}),
    do: {:local_branch_only, %SafetyDecision{allowed: false, delivery_mode: :local_branch_only, blocker_code: safe_blocker_atom(code), local_branch: branch}}

  defp decode_publish_error(%{"error" => err}), do: {:rejected, err}
  defp decode_publish_error(_), do: :rejected

  defp safe_blocker_atom("production_reachability_uncertain"), do: :production_reachability_uncertain
  defp safe_blocker_atom("production_automation_reaches_prod"), do: :production_automation_reaches_prod
  defp safe_blocker_atom("protected_branch_pattern"), do: :protected_branch_pattern
  defp safe_blocker_atom("unsafe_branch_prefix"), do: :unsafe_branch_prefix
  defp safe_blocker_atom("draft_pr_required"), do: :draft_pr_required
  defp safe_blocker_atom("read_only_mode"), do: :read_only_mode
  defp safe_blocker_atom(_), do: :safety_blocked

  defp resolve_target_branch(project, run, params) do
    fetch_str(params, :target_branch) ||
      fetch_str(params, :head_branch) ||
      "#{project.safe_publish_branch_prefix || "beam/"}run-#{String.slice(run.id, 0, 8)}"
  end

  defp default_pr_body(run, candidate_sha) do
    "Automated draft PR for Beam run `#{run.id}`.\n\nCandidate commit: `#{candidate_sha}`\nGoal: #{Redactor.redact(run.goal)}"
  end

  defp extract_publisher_opts(opts) do
    base = Keyword.get(opts, :publisher_opts, [])

    base
    |> maybe_put_kw(:adapter, Keyword.get(opts, :publisher_adapter) || Keyword.get(opts, :adapter))
    |> maybe_put_kw(:server, Keyword.get(opts, :provider_server) || Keyword.get(opts, :server))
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

  defp maybe_append(list, true, item), do: list ++ [item]
  defp maybe_append(list, false, _item), do: list

  defp maybe_put_kw(kw, _key, nil), do: kw
  defp maybe_put_kw(kw, key, val), do: Keyword.put(kw, key, val)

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

  defp fetch_str(map, key) when is_map(map) and is_atom(key) do
    val =
      case Map.fetch(map, key) do
        {:ok, v} when not is_nil(v) -> v
        _ -> Map.get(map, Atom.to_string(key))
      end

    case val do
      s when is_binary(s) ->
        trimmed = String.trim(s)
        if trimmed == "", do: nil, else: trimmed

      _ ->
        nil
    end
  end

  defp fetch_str(_, _), do: nil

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
end
