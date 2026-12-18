defmodule Beam.Runs.Snapshots do
  @moduledoc false
  alias Beam.Runs.Parameters
  alias Beam.Runs.Persistence
  alias Beam.Runs.Receipts
  import Ecto.Query
  alias Beam.Auth
  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Repo
  alias Beam.Runs.RunServer
  alias Beam.Sandbox.Policy, as: SandboxPolicy
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.Validations

  def attach_snapshot(arg1, arg2, arg3, opts \\ [])

  def attach_snapshot(%Auth.Operator{} = actor, run_id, snapshot, opts)
      when is_binary(run_id) and is_map(snapshot) do
    do_attach_snapshot(run_id, snapshot, actor, opts)
  end

  def attach_snapshot(run_id, snapshot, actor, opts)
      when is_binary(run_id) and is_map(snapshot) do
    do_attach_snapshot(run_id, snapshot, actor, opts)
  end

  defp do_attach_snapshot(run_id, snapshot, actor, opts) do
    Auth.authorize!(actor, :attach_snapshot, {:run, run_id})
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    request_id = Parameters.fetch_str(snapshot, :request_id, nil)

    attached_from_decision_id =
      Parameters.fetch_str(snapshot, :attached_from_decision_id, nil)

    explicit_task_id = Parameters.fetch_str(snapshot, :task_id, nil)

    Persistence.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)

      clean_entry =
        snapshot
        |> Map.drop([:request_id, "request_id"])
        |> normalize_snapshot_entry()
        |> Redactor.redact()

      payload = %{command: "attach_snapshot", run_id: run_id, snapshot: clean_entry}

      tx_res =
        Persistence.run_in_immediate_tx(repo, fn ->
          with :ok <-
                 Receipts.check_optional_receipt(
                   repo,
                   "run:#{run_id}",
                   request_id,
                   payload
                 ) do
            case repo.get(Run, run_id) do
              nil ->
                {:error, :run_not_found}

              %Run{} = run ->
                existing =
                  case Jason.decode(run.data_sources_json || "[]") do
                    {:ok, list} when is_list(list) -> list
                    _ -> []
                  end

                updated_sources = existing ++ [clean_entry]
                new_inputs_digest = SandboxPolicy.compute_inputs_digest(updated_sources)

                repo.query!(
                  "UPDATE runs SET data_sources_json = ?1, updated_at = ?2 WHERE id = ?3",
                  [Jason.encode!(updated_sources), now_iso, run.id]
                )

                # Invalidate run-scoped pending decisions whose inputs_digest drifted, emitting decision_invalidated
                drifted_decisions =
                  PendingDecision
                  |> where(
                    [d],
                    d.run_id == ^run.id and
                      is_nil(d.task_id) and
                      d.status == "pending" and
                      d.inputs_digest != ^new_inputs_digest
                  )
                  |> order_by([d], asc: d.inserted_at, asc: d.id)
                  |> repo.all()

                drift_events =
                  Enum.flat_map(drifted_decisions, fn dec ->
                    %{num_rows: changed} =
                      repo.query!(
                        "UPDATE pending_decisions SET status = 'invalidated', updated_at = ?1 WHERE id = ?2 AND status = 'pending'",
                        [now_iso, dec.id]
                      )

                    if changed == 1 do
                      [
                        Events.append_event!(
                          run.id,
                          %{
                            event_type: "decision_invalidated",
                            entity_type: "pending_decision",
                            entity_id: dec.id,
                            actor: actor.id,
                            occurred_at: now_utc,
                            payload: %{
                              decision_id: dec.id,
                              decision_kind: dec.decision_kind,
                              task_id: dec.task_id,
                              reason: "snapshot_attached_inputs_changed"
                            }
                          },
                          repo: repo
                        )
                      ]
                    else
                      []
                    end
                  end)

                # If attached_from_decision_id (or task_id) targets a task, append fixture & unblock blocked -> ready
                {task_events, unblocked_task_id} =
                  attach_snapshot_to_target_task!(
                    repo,
                    run,
                    clean_entry,
                    attached_from_decision_id,
                    explicit_task_id,
                    actor.id,
                    now_utc,
                    now_iso
                  )

                updated = repo.get!(Run, run.id)

                Receipts.record_optional_receipt!(
                  repo,
                  "run:#{run_id}",
                  request_id,
                  "attach_snapshot",
                  payload,
                  %{
                    run_id: run.id,
                    inputs_digest: new_inputs_digest,
                    unblocked_task_id: unblocked_task_id
                  },
                  run.id,
                  actor.id
                )

                ev =
                  Events.append_event!(
                    run.id,
                    %{
                      event_type: "snapshot_attached",
                      entity_type: "run",
                      entity_id: run.id,
                      actor: actor.id,
                      occurred_at: now_utc,
                      payload: %{
                        snapshot: clean_entry,
                        inputs_digest: new_inputs_digest,
                        attached_from_decision_id: attached_from_decision_id,
                        unblocked_task_id: unblocked_task_id
                      }
                    },
                    repo: repo
                  )

                {:ok,
                 {:updated, updated, drift_events ++ task_events ++ [ev],
                  not is_nil(unblocked_task_id)}}
            end
          end
        end)

      case tx_res do
        {:ok, {:replayed, _}} ->
          {:ok, repo.get!(Run, run_id)}

        {:ok, {:updated, run, events, unblocked?}} ->
          Persistence.maybe_broadcast(repo, broadcast?, events)

          if unblocked? or RunServer.whereis(run.id) != nil do
            RunServer.kick(run.id)
          end

          {:ok, run}

        {:error, reason} ->
          {:error, reason}
      end
    end)
  end

  defp attach_snapshot_to_target_task!(
         repo,
         run,
         entry,
         decision_id,
         explicit_task_id,
         actor_id,
         now_utc,
         now_iso
       ) do
    {target_task_id, decision_events} =
      cond do
        is_binary(decision_id) and decision_id != "" ->
          case repo.get(PendingDecision, decision_id) do
            %PendingDecision{run_id: rid} = dec when rid == run.id ->
              inv_ev =
                if dec.status == "pending" do
                  %{num_rows: changed} =
                    repo.query!(
                      "UPDATE pending_decisions SET status = 'invalidated', updated_at = ?1 WHERE id = ?2 AND status = 'pending'",
                      [now_iso, dec.id]
                    )

                  if changed == 1 do
                    [
                      Events.append_event!(
                        run.id,
                        %{
                          event_type: "decision_invalidated",
                          entity_type: "pending_decision",
                          entity_id: dec.id,
                          actor: actor_id,
                          occurred_at: now_utc,
                          payload: %{
                            decision_id: dec.id,
                            decision_kind: dec.decision_kind,
                            task_id: dec.task_id,
                            reason: "replaced_by_local_snapshot"
                          }
                        },
                        repo: repo
                      )
                    ]
                  else
                    []
                  end
                else
                  []
                end

              {dec.task_id || explicit_task_id, inv_ev}

            _ ->
              {explicit_task_id, []}
          end

        true ->
          {explicit_task_id, []}
      end

    if is_binary(target_task_id) and target_task_id != "" do
      case repo.get(Task, target_task_id) do
        %Task{run_id: rid} = task when rid == run.id ->
          existing_refs =
            case Jason.decode(task.input_refs_json || "[]") do
              {:ok, list} when is_list(list) -> list
              _ -> []
            end

          updated_refs = existing_refs ++ [entry]
          updated_refs_json = Jason.encode!(updated_refs)

          if task.status in ["blocked", "awaiting_approval"] do
            repo.query!(
              """
              UPDATE tasks
              SET input_refs_json = ?1,
                  status = 'ready',
                  finding_status = CASE WHEN finding_status = 'unverified' THEN 'none' ELSE finding_status END,
                  updated_at = ?2
              WHERE id = ?3
              """,
              [updated_refs_json, now_iso, task.id]
            )

            # If run itself was blocked waiting on this task, restore to running
            repo.query!(
              "UPDATE runs SET status = 'running', updated_at = ?1 WHERE id = ?2 AND status = 'blocked'",
              [now_iso, run.id]
            )

            {decision_events, task.id}
          else
            repo.query!(
              "UPDATE tasks SET input_refs_json = ?1, updated_at = ?2 WHERE id = ?3",
              [updated_refs_json, now_iso, task.id]
            )

            {decision_events, nil}
          end

        _ ->
          {decision_events, nil}
      end
    else
      {decision_events, nil}
    end
  end

  def normalize_snapshot_entry(map) when is_map(map) do
    str_map = Map.new(map, fn {k, v} -> {to_string(k), v} end)

    host_path =
      cond do
        is_binary(str_map["host_path"]) and String.trim(str_map["host_path"]) != "" ->
          String.trim(str_map["host_path"])

        is_binary(str_map["path"]) and String.trim(str_map["path"]) != "" ->
          String.trim(str_map["path"])

        is_binary(str_map["source_ref"]) and local_snapshot_path?(str_map["source_ref"]) ->
          String.trim(str_map["source_ref"])

        true ->
          nil
      end

    if is_binary(host_path) do
      Map.put(str_map, "host_path", host_path)
    else
      str_map
    end
  end

  def normalize_snapshot_entry(other), do: other

  defp local_snapshot_path?(ref) when is_binary(ref) do
    trimmed = String.trim(ref)

    trimmed != "" and
      (String.starts_with?(trimmed, "/") or String.starts_with?(trimmed, "./") or
         File.exists?(trimmed))
  end

  defp local_snapshot_path?(_), do: false
end
