defmodule Beam.Runs.Controls do
  @moduledoc false
  alias Beam.Runs.ActiveSlot
  alias Beam.Runs.Parameters
  alias Beam.Runs.Persistence
  alias Beam.Runs.Receipts
  alias Beam.Runs.Termination
  alias Beam.Auth
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Runs.RunServer
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations
  @terminal_statuses Run.terminal_statuses()

  # ---------------------------------------------------------------------------
  # 1. Create & Start Run (One-Active-Run Lock + creation_request_id Dedup)
  # ---------------------------------------------------------------------------

  def pause_run(run_id, arg2, arg3 \\ [])

  def pause_run(%Auth.Operator{} = actor, run_id, params)
      when is_binary(run_id) and is_map(params) do
    pause_run(run_id, params, actor, [])
  end

  def pause_run(run_id, params, actor)
      when is_binary(run_id) and is_map(params) and not is_list(actor) do
    pause_run(run_id, params, actor, [])
  end

  def pause_run(run_id, actor, opts) when is_binary(run_id) and is_list(opts) do
    pause_run(run_id, %{}, actor, opts)
  end

  def pause_run(%Auth.Operator{} = actor, run_id, params, opts)
      when is_binary(run_id) and is_map(params) and is_list(opts) do
    pause_run(run_id, params, actor, opts)
  end

  def pause_run(run_id, params, actor, opts)
      when is_binary(run_id) and is_map(params) and is_list(opts) do
    Auth.authorize!(actor, :pause_run, {:run, run_id})
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    request_id = Parameters.fetch_str(params, :request_id, nil)

    Persistence.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)

      tx_res =
        Persistence.run_in_immediate_tx(repo, fn ->
          with :ok <-
                 Receipts.check_optional_receipt(repo, "run:#{run_id}", request_id, %{
                   command: "pause_run",
                   run_id: run_id
                 }) do
            case repo.get(Run, run_id) do
              nil ->
                {:error, :run_not_found}

              %Run{status: status} when status in @terminal_statuses ->
                {:error, {:run_already_terminal, status}}

              %Run{} = run ->
                repo.query!(
                  "UPDATE runs SET status = 'paused', pause_new_work = 1, updated_at = ?1 WHERE id = ?2",
                  [now_iso, run.id]
                )

                updated = repo.get!(Run, run.id)

                Receipts.record_optional_receipt!(
                  repo,
                  "run:#{run_id}",
                  request_id,
                  "pause_run",
                  %{command: "pause_run", run_id: run_id},
                  %{run_id: run.id, status: "paused"},
                  run.id,
                  actor.id
                )

                ev =
                  Events.append_event!(
                    run.id,
                    %{
                      event_type: "run_paused",
                      entity_type: "run",
                      entity_id: run.id,
                      actor: actor.id,
                      occurred_at: now_utc,
                      payload: %{previous_status: run.status, status: "paused"}
                    },
                    repo: repo
                  )

                {:ok, {:updated, updated, [ev]}}
            end
          end
        end)

      case tx_res do
        {:ok, {:replayed, _receipt}} ->
          {:ok, repo.get!(Run, run_id)}

        {:ok, {:updated, run, events}} ->
          Persistence.maybe_broadcast(repo, broadcast?, events)
          RunServer.pause(run_id)
          {:ok, run}

        {:error, reason} ->
          {:error, reason}
      end
    end)
  end

  def resume_run(run_id, arg2, arg3 \\ [])

  def resume_run(%Auth.Operator{} = actor, run_id, params)
      when is_binary(run_id) and is_map(params) do
    resume_run(run_id, params, actor, [])
  end

  def resume_run(run_id, params, actor)
      when is_binary(run_id) and is_map(params) and not is_list(actor) do
    resume_run(run_id, params, actor, [])
  end

  def resume_run(run_id, actor, opts) when is_binary(run_id) and is_list(opts) do
    resume_run(run_id, %{}, actor, opts)
  end

  def resume_run(%Auth.Operator{} = actor, run_id, params, opts)
      when is_binary(run_id) and is_map(params) and is_list(opts) do
    resume_run(run_id, params, actor, opts)
  end

  def resume_run(run_id, params, actor, opts)
      when is_binary(run_id) and is_map(params) and is_list(opts) do
    Auth.authorize!(actor, :resume_run, {:run, run_id})
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    request_id = Parameters.fetch_str(params, :request_id, nil)

    Persistence.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)

      tx_res =
        Persistence.run_in_immediate_tx(repo, fn ->
          with :ok <-
                 Receipts.check_optional_receipt(repo, "run:#{run_id}", request_id, %{
                   command: "resume_run",
                   run_id: run_id
                 }) do
            case repo.get(Run, run_id) do
              nil ->
                {:error, :run_not_found}

              %Run{status: status} when status in @terminal_statuses ->
                {:error, {:run_already_terminal, status}}

              %Run{} = run ->
                repo.query!(
                  "UPDATE runs SET status = 'running', pause_new_work = 0, updated_at = ?1 WHERE id = ?2",
                  [now_iso, run.id]
                )

                updated = repo.get!(Run, run.id)

                Receipts.record_optional_receipt!(
                  repo,
                  "run:#{run_id}",
                  request_id,
                  "resume_run",
                  %{command: "resume_run", run_id: run_id},
                  %{run_id: run.id, status: "running"},
                  run.id,
                  actor.id
                )

                ev =
                  Events.append_event!(
                    run.id,
                    %{
                      event_type: "run_resumed",
                      entity_type: "run",
                      entity_id: run.id,
                      actor: actor.id,
                      occurred_at: now_utc,
                      payload: %{previous_status: run.status, status: "running"}
                    },
                    repo: repo
                  )

                {:ok, {:updated, updated, [ev]}}
            end
          end
        end)

      case tx_res do
        {:ok, {:replayed, _receipt}} ->
          {:ok, repo.get!(Run, run_id)}

        {:ok, {:updated, run, events}} ->
          Persistence.maybe_broadcast(repo, broadcast?, events)
          RunServer.resume(run_id)
          {:ok, run}

        {:error, reason} ->
          {:error, reason}
      end
    end)
  end

  def cancel_run(run_id, arg2, arg3 \\ [])

  def cancel_run(%Auth.Operator{} = actor, run_id, params)
      when is_binary(run_id) and is_map(params) do
    cancel_run(run_id, params, actor, [])
  end

  def cancel_run(run_id, params, actor)
      when is_binary(run_id) and is_map(params) and not is_list(actor) do
    cancel_run(run_id, params, actor, [])
  end

  def cancel_run(run_id, actor, opts) when is_binary(run_id) and is_list(opts) do
    cancel_run(run_id, %{}, actor, opts)
  end

  def cancel_run(%Auth.Operator{} = actor, run_id, params, opts)
      when is_binary(run_id) and is_map(params) and is_list(opts) do
    cancel_run(run_id, params, actor, opts)
  end

  def cancel_run(run_id, params, actor, opts)
      when is_binary(run_id) and is_map(params) and is_list(opts) do
    Auth.authorize!(actor, :cancel_run, {:run, run_id})

    Termination.transition_terminal_run(
      run_id,
      "cancelled",
      "run_cancelled",
      params,
      actor,
      opts
    )
  end

  def complete_run(run_id, arg2, arg3 \\ [])

  def complete_run(%Auth.Operator{} = actor, run_id, params)
      when is_binary(run_id) and is_map(params) do
    complete_run(run_id, params, actor, [])
  end

  def complete_run(run_id, params, actor)
      when is_binary(run_id) and is_map(params) and not is_list(actor) do
    complete_run(run_id, params, actor, [])
  end

  def complete_run(run_id, actor, opts) when is_binary(run_id) and is_list(opts) do
    complete_run(run_id, %{}, actor, opts)
  end

  def complete_run(%Auth.Operator{} = actor, run_id, params, opts)
      when is_binary(run_id) and is_map(params) and is_list(opts) do
    complete_run(run_id, params, actor, opts)
  end

  def complete_run(run_id, params, actor, opts)
      when is_binary(run_id) and is_map(params) and is_list(opts) do
    Auth.authorize!(actor, :complete_run, {:run, run_id})

    target_status =
      if Parameters.fetch_str(params, :status, "completed") == "failed",
        do: "failed",
        else: "completed"

    event_type = if target_status == "failed", do: "run_failed", else: "run_completed"

    Termination.transition_terminal_run(
      run_id,
      target_status,
      event_type,
      params,
      actor,
      opts
    )
  end

  def transition_orchestrator_status(run_id, target_status, opts \\ [])
      when is_binary(run_id) and
             target_status in ["awaiting_review", "blocked", "completed", "failed", "cancelled"] do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    reason = Keyword.get(opts, :reason)
    actor = opts |> Keyword.get(:actor, "run_server") |> to_string()
    stop_server? = Keyword.get(opts, :stop_server, true)

    event_type =
      case target_status do
        "completed" -> "run_completed"
        "failed" -> "run_failed"
        "cancelled" -> "run_cancelled"
        _ -> "run_status_changed"
      end

    Persistence.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)
      terminal? = target_status in @terminal_statuses

      tx_res =
        Persistence.run_in_immediate_tx(repo, fn ->
          case repo.get(Run, run_id) do
            nil ->
              {:error, :run_not_found}

            %Run{status: ^target_status} = existing ->
              if terminal?, do: ActiveSlot.release_active_run_slot!(repo, run_id)
              {:ok, {:updated, existing, [], []}}

            %Run{status: cur} = existing when cur in @terminal_statuses ->
              {:ok, {:updated, existing, [], []}}

            %Run{} = run ->
              if terminal? do
                repo.query!(
                  """
                  UPDATE runs
                  SET status = ?1,
                      pause_new_work = 1,
                      blocker_summary = COALESCE(?2, blocker_summary),
                      completed_at = COALESCE(completed_at, ?3),
                      updated_at = ?3
                  WHERE id = ?4
                  """,
                  [target_status, reason, now_iso, run.id]
                )
              else
                repo.query!(
                  """
                  UPDATE runs
                  SET status = ?1,
                      blocker_summary = COALESCE(?2, blocker_summary),
                      updated_at = ?3
                  WHERE id = ?4
                  """,
                  [target_status, reason, now_iso, run.id]
                )
              end

              {extra_events, worktree_attempts} =
                if target_status == "cancelled" do
                  Termination.cancel_run_children_in_tx!(
                    repo,
                    run,
                    actor,
                    now_utc,
                    now_iso
                  )
                else
                  {[], []}
                end

              if terminal?, do: ActiveSlot.release_active_run_slot!(repo, run.id)

              updated = repo.get!(Run, run.id)

              ev =
                Events.append_event!(
                  run.id,
                  %{
                    event_type: event_type,
                    entity_type: "run",
                    entity_id: run.id,
                    actor: actor,
                    occurred_at: now_utc,
                    payload: %{previous_status: run.status, status: target_status, reason: reason}
                  },
                  repo: repo
                )

              {:ok, {:updated, updated, extra_events ++ [ev], worktree_attempts}}
          end
        end)

      case tx_res do
        {:ok, {:updated, run, events, worktree_attempts}} ->
          Termination.cleanup_cancelled_worktrees(repo, run, worktree_attempts, opts)
          Persistence.maybe_broadcast(repo, broadcast?, events)

          if terminal? and stop_server? do
            Termination.stop_run_server_unless_self(run.id)
          end

          {:ok, run}

        {:error, reason} ->
          {:error, reason}
      end
    end)
  end
end
