defmodule Beam.Publishing.Gates do
  @moduledoc false
  alias Beam.Publishing.Confirmation
  alias Beam.Publishing.PublicationContext
  alias Beam.Publishing.TaskState
  alias Beam.Publishing.Verification
  import Ecto.Query
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Git.Publisher
  alias Beam.Git.Safety
  alias Beam.Git.Publisher.PRIdentity
  alias Beam.Git.Safety.Decision, as: SafetyDecision
  alias Beam.Schemas.EvidenceItem
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.Validations
  alias Beam.Verification.Runner, as: VerificationRunner

  def reconcile_external_publish_action(%ExternalAction{} = ext_action, opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    publisher_opts = PublicationContext.extract_publisher_opts(opts)

    params = PublicationContext.decode_json_map(ext_action.target_params_json)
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
        Confirmation.finalize_confirmed_pr(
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
          PublicationContext.run_in_immediate_tx(repo, fn ->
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
              TaskState.release_git_slot_for_attempt_in_tx!(
                repo,
                ext_action.attempt_id
              )

              TaskState.safe_release_attempt_holds_in_tx!(
                repo,
                run.id,
                ext_action.attempt_id,
                now_utc
              )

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

            {:ok,
             %{
               status: :not_found_aborted,
               external_action: repo.get!(ExternalAction, ext_action.id),
               event: event
             }}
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

  def evaluate_gates(repo, run, project, now_utc, opts) do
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

    review_target_sha =
      cond do
        has_candidate? ->
          candidate_sha

        run.read_only_mode == true and is_binary(run.head_commit_sha) and
            run.head_commit_sha != "" ->
          run.head_commit_sha

        true ->
          nil
      end

    critical_satisfied? =
      if critical_required? do
        is_binary(review_target_sha) and
          (run.opus_final_review_candidate_sha == review_target_sha or
             run.human_critical_review_candidate_sha == review_target_sha)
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
      |> PublicationContext.maybe_append(not writable?, :read_only_mode)
      |> PublicationContext.maybe_append(not has_candidate?, :no_candidate_commit)
      |> Kernel.++(if(has_candidate?, do: check_blockers, else: []))
      |> PublicationContext.maybe_append(
        not critical_satisfied?,
        :critical_review_required
      )
      |> PublicationContext.maybe_append(
        not safety_allowed?,
        safety_decision.blocker_code || :safety_blocked
      )
      |> Enum.uniq()

    can_deliver_local? = writable? and has_candidate? and checks_valid? and critical_satisfied?
    provider = Publisher.adapter(PublicationContext.extract_publisher_opts(opts))

    can_publish_pr? =
      can_deliver_local? and safety_allowed? and provider != Beam.UnconfiguredProvider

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
      publisher: provider,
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
      |> where(
        [t],
        t.run_id == ^run.id and t.kind == "verify" and t.status not in ["superseded", "cancelled"]
      )
      |> repo.all()

    passing_task_ids = MapSet.new(applicable_passing, & &1.task_id)

    missing_verify_tasks? =
      Enum.any?(verify_tasks, fn vt ->
        not MapSet.member?(passing_task_ids, vt.id)
      end)

    reproducer_satisfied? =
      if is_binary(run.frozen_reproducer_digest) do
        repro_identity =
          Verification.load_baseline_reproducer_identity(repo, run, project)

        Enum.any?(applicable_passing, fn ev ->
          ev.frozen_reproducer_digest == run.frozen_reproducer_digest and
            Verification.matches_reproducer_identity?(
              ev,
              repro_identity,
              verify_tasks
            )
        end)
      else
        true
      end

    has_any_passing? = applicable_passing != []

    blockers =
      []
      |> PublicationContext.maybe_append(
        not has_any_passing?,
        :missing_valid_verification_checks
      )
      |> PublicationContext.maybe_append(
        missing_verify_tasks?,
        :required_verify_tasks_incomplete
      )
      |> PublicationContext.maybe_append(
        not reproducer_satisfied?,
        :frozen_reproducer_not_verified_on_candidate
      )

    valid? = blockers == []
    {valid?, Enum.map(applicable_passing, & &1.id), blockers}
  end

  def check_local_delivery_gates(gates, params) do
    expected_sha = PublicationContext.fetch_str(params, :candidate_commit_sha)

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
end
