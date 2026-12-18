defmodule Beam.Publishing.Confirmation do
  @moduledoc false
  alias Beam.Publishing.PublicationContext
  alias Beam.Publishing.TaskState
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Git.Publisher.PRIdentity
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.Validations

  def finalize_confirmed_pr(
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
      |> PublicationContext.decode_json_map()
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
      PublicationContext.run_in_immediate_tx(repo, fn ->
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
          TaskState.complete_publish_task_in_tx!(
            repo,
            run.id,
            task_id,
            attempt_id,
            pr.head_sha || ext_action.candidate_commit_sha,
            reconciled?,
            now_utc,
            now_iso
          )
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
          PublicationContext.record_receipt!(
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

  def mark_publish_error(
        repo,
        actor_id,
        run,
        ext_action,
        task_id,
        attempt_id,
        reason,
        receipt_ctx,
        now_utc,
        broadcast?
      ) do
    now_iso = Validations.iso8601_usec(now_utc)
    summary = reason |> inspect() |> Redactor.redact()
    uncertain? = reason == :provider_timeout
    next_status = if uncertain?, do: "uncertain_needs_reconcile", else: "failed"

    tx_res =
      PublicationContext.run_in_immediate_tx(repo, fn ->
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
          TaskState.release_git_slot_for_attempt_in_tx!(repo, attempt_id)

          TaskState.safe_release_attempt_holds_in_tx!(
            repo,
            run.id,
            attempt_id,
            now_utc
          )

          repo.query!(
            """
            UPDATE task_attempts
            SET outcome_status = ?1,
                error_code = 'publish_provider_error',
                error_summary = ?2,
                finished_at = ?3
            WHERE id = ?4 AND outcome_status = 'in_progress'
            """,
            [
              if(uncertain?, do: "needs_reconciliation", else: "failed"),
              summary,
              now_iso,
              attempt_id
            ]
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
          PublicationContext.record_receipt!(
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
end
