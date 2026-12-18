defmodule Beam.Approvals.FetchResults do
  @moduledoc false
  alias Beam.Approvals.DecisionContext
  alias Beam.Approvals.Persistence
  alias Beam.Approvals.Resources
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Connectors.Source.FetchResult
  alias Beam.Schemas.ArtifactRecord
  alias Beam.Schemas.ExternalAction
  alias Beam.Schemas.Task
  alias Beam.Schemas.Validations
  @default_fixture_max_bytes 1_048_576
  @hard_max_fixture_bytes 10 * 1024 * 1024
  @fixture_retention_days 30

  def finalize_connector_fetch_tx(
        repo,
        ext_action,
        decision,
        %FetchResult{} = fetch_result,
        now_utc,
        reconciled?
      ) do
    now_iso = Validations.iso8601_usec(now_utc)

    if not is_integer(fetch_result.byte_size) or fetch_result.byte_size < 0 or
         fetch_result.byte_size > @hard_max_fixture_bytes do
      repo.rollback({:fixture_verification_failed, :max_bytes_ceiling_exceeded})
    end

    max_bytes =
      min(max(fetch_result.byte_size, @default_fixture_max_bytes), @hard_max_fixture_bytes)

    artifact_cs =
      ArtifactRecord.changeset(%ArtifactRecord{}, %{
        id: Validations.uuid7(),
        run_id: ext_action.run_id,
        task_id: ext_action.task_id,
        attempt_id: ext_action.attempt_id,
        artifact_kind: "fetched_fixture",
        storage_path: fetch_result.fixture_path,
        content_type: DecisionContext.content_type_for_format(fetch_result.format),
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
          attach_fixture_and_ready_task!(
            repo,
            ext_action,
            decision,
            artifact,
            fetch_result,
            now_iso
          )
        end

        event_type =
          if reconciled?, do: "connector_fetch_reconciled", else: "connector_fetch_succeeded"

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
        existing_refs = Resources.decode_json_list(task.input_refs_json)

        fixture_ref = %{
          "kind" => "fetched_fixture",
          "host_path" => fetch_result.fixture_path,
          "mount_as" => DecisionContext.fixture_mount_as(fetch_result.resource_canonical),
          "sha256" => fetch_result.content_sha256,
          "byte_size" => fetch_result.byte_size,
          "artifact_id" => artifact.id,
          "external_action_id" => ext_action.id,
          "pending_decision_id" => decision.id,
          "read_only" => true
        }

        updated_refs =
          if Enum.any?(existing_refs, fn r ->
               is_map(r) and r["external_action_id"] == ext_action.id
             end) do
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

  def mark_fetch_failed(repo, ext_action, reason, opts, broadcast?) do
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    now_iso = Validations.iso8601_usec(now_utc)
    summary = reason |> inspect() |> Redactor.redact()

    tx_res =
      Persistence.run_in_immediate_tx(repo, fn ->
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
end
