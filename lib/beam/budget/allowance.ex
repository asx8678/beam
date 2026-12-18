defmodule Beam.Budget.Allowance do
  @moduledoc false
  alias Beam.Budget.Persistence
  import Ecto.Query
  alias Beam.Auth
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations

  def increase_opus_budget(arg1, arg2, arg3, opts \\ [])

  def increase_opus_budget(%Auth.Operator{} = actor, run_id, params, opts)
      when is_binary(run_id) and is_map(params) do
    do_increase_opus_budget(run_id, params, actor, opts)
  end

  def increase_opus_budget(run_id, params, actor, opts)
      when is_binary(run_id) and is_map(params) do
    do_increase_opus_budget(run_id, params, actor, opts)
  end

  defp do_increase_opus_budget(run_id, params, actor, opts) do
    Auth.authorize!(actor, :increase_opus_budget, {:run, run_id})
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    delta = Persistence.fetch_int(params, :delta, 1)
    request_id = Persistence.fetch_str(params, :request_id, nil)

    reason =
      Persistence.fetch_str(params, :reason, nil) ||
        Persistence.fetch_str(params, :note, "Operator approved Opus budget increase")

    cond do
      not is_integer(delta) or delta <= 0 ->
        {:error, :invalid_budget_delta}

      not is_binary(request_id) or String.trim(request_id) == "" ->
        {:error, :missing_request_id}

      true ->
        Persistence.with_optional_dynamic_repo(
          repo,
          Keyword.get(opts, :dynamic_repo),
          fn ->
            now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
            now_iso = Validations.iso8601_usec(now_utc)
            scope_key = "run:#{run_id}"
            payload = %{command: "increase_opus_budget", run_id: run_id, delta: delta}
            digest = Events.payload_digest(payload)

            tx_res =
              Persistence.run_in_immediate_tx(repo, fn ->
                case Events.check_command_receipt(scope_key, request_id, digest, repo: repo) do
                  {:replayed, _receipt} ->
                    case repo.get(Run, run_id) do
                      %Run{} = run -> {:ok, {run, []}}
                      nil -> {:error, :run_not_found}
                    end

                  {:error, :request_id_conflict} ->
                    {:error, :request_id_conflict}

                  :miss ->
                    case repo.get(Run, run_id) do
                      nil ->
                        {:error, :run_not_found}

                      %Run{} = run ->
                        new_allowance = run.opus_turn_allowance + delta

                        repo.query!(
                          """
                          UPDATE runs
                          SET opus_turn_allowance = ?1,
                              updated_at = ?2
                          WHERE id = ?3
                          """,
                          [new_allowance, now_iso, run_id]
                        )

                        pending_budget_decisions =
                          PendingDecision
                          |> where(
                            [d],
                            d.run_id == ^run_id and
                              d.decision_kind == "budget_increase" and
                              d.status == "pending"
                          )
                          |> order_by([d], asc: d.inserted_at, asc: d.id)
                          |> repo.all()

                        closed_decision_events =
                          Enum.flat_map(pending_budget_decisions, fn decision ->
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
                                [actor.id, now_iso, request_id, reason, decision.id]
                              )

                            if changed == 1 do
                              [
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
                                      decision_kind: "budget_increase",
                                      delta: delta,
                                      opus_turn_allowance: new_allowance,
                                      request_id: request_id
                                    }
                                  },
                                  repo: repo
                                )
                              ]
                            else
                              []
                            end
                          end)

                        updated_run = repo.get!(Run, run_id)

                        {:ok, _receipt} =
                          Events.record_command_receipt(
                            scope_key,
                            request_id,
                            "increase_opus_budget",
                            %{run_id: run_id, delta: delta, opus_turn_allowance: new_allowance},
                            repo: repo,
                            run_id: run_id,
                            actor: actor.id,
                            payload_digest: digest
                          )

                        event =
                          Events.append_event!(
                            run_id,
                            %{
                              event_type: "opus_budget_increased",
                              entity_type: "run",
                              entity_id: run_id,
                              actor: actor.id,
                              occurred_at: now_utc,
                              payload: %{
                                delta: delta,
                                previous_allowance: run.opus_turn_allowance,
                                opus_turn_allowance: new_allowance,
                                request_id: request_id,
                                reason: reason
                              }
                            },
                            repo: repo
                          )

                        {:ok, {updated_run, closed_decision_events ++ [event]}}
                    end
                end
              end)

            Persistence.unwrap_and_broadcast(repo, broadcast?, tx_res)
          end
        )
    end
  end
end
