defmodule Beam.Budget.CriticalReview do
  @moduledoc false
  alias Beam.Budget.Persistence
  import Ecto.Query
  alias Beam.Auth
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Sandbox.Policy, as: SandboxPolicy
  alias Beam.Schemas.PendingDecision
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations

  def record_human_critical_review(arg1, arg2, arg3, opts \\ [])

  def record_human_critical_review(%Auth.Operator{} = actor, run_id, params, opts)
      when is_binary(run_id) and is_map(params) do
    do_record_human_critical_review(run_id, params, actor, opts)
  end

  def record_human_critical_review(run_id, params, actor, opts)
      when is_binary(run_id) and is_map(params) do
    do_record_human_critical_review(run_id, params, actor, opts)
  end

  defp do_record_human_critical_review(run_id, params, actor, opts) do
    Auth.authorize!(actor, :record_human_critical_review, {:run, run_id})
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    raw_sha = Persistence.fetch_str(params, :candidate_commit_sha, nil)
    request_id = Persistence.fetch_str(params, :request_id, nil)

    note =
      Persistence.fetch_str(params, :note, nil) ||
        Persistence.fetch_str(
          params,
          :decision_note,
          "Human critical review approved"
        )

    cond do
      not is_binary(raw_sha) or not SandboxPolicy.valid_commit_sha?(raw_sha) ->
        {:error, :invalid_candidate_commit_sha}

      not is_binary(request_id) or String.trim(request_id) == "" ->
        {:error, :missing_request_id}

      true ->
        candidate_sha = raw_sha |> String.trim() |> String.downcase()

        Persistence.with_optional_dynamic_repo(
          repo,
          Keyword.get(opts, :dynamic_repo),
          fn ->
            now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
            now_iso = Validations.iso8601_usec(now_utc)
            scope_key = "run:#{run_id}"

            payload = %{
              command: "record_human_critical_review",
              run_id: run_id,
              candidate_commit_sha: candidate_sha
            }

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
                        active_sha = run.candidate_commit_sha || run.head_commit_sha

                        if active_sha != candidate_sha do
                          {:error,
                           {:candidate_commit_mismatch,
                            %{expected: active_sha, provided: candidate_sha}}}
                        else
                          repo.query!(
                            """
                            UPDATE runs
                            SET human_critical_review_candidate_sha = ?1,
                                updated_at = ?2
                            WHERE id = ?3
                            """,
                            [candidate_sha, now_iso, run_id]
                          )

                          pending_review_decisions =
                            PendingDecision
                            |> where(
                              [d],
                              d.run_id == ^run_id and
                                d.decision_kind == "human_critical_review" and
                                d.status == "pending" and
                                d.candidate_commit_sha == ^candidate_sha
                            )
                            |> order_by([d], asc: d.inserted_at, asc: d.id)
                            |> repo.all()

                          closed_decision_events =
                            Enum.flat_map(pending_review_decisions, fn decision ->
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
                                        decision_kind: "human_critical_review",
                                        candidate_commit_sha: candidate_sha,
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
                              "record_human_critical_review",
                              %{run_id: run_id, candidate_commit_sha: candidate_sha},
                              repo: repo,
                              run_id: run_id,
                              actor: actor.id,
                              payload_digest: digest
                            )

                          event =
                            Events.append_event!(
                              run_id,
                              %{
                                event_type: "human_critical_review_recorded",
                                entity_type: "run",
                                entity_id: run_id,
                                actor: actor.id,
                                occurred_at: now_utc,
                                payload: %{
                                  candidate_commit_sha: candidate_sha,
                                  request_id: request_id,
                                  note: note
                                }
                              },
                              repo: repo
                            )

                          {:ok, {updated_run, closed_decision_events ++ [event]}}
                        end
                    end
                end
              end)

            Persistence.unwrap_and_broadcast(repo, broadcast?, tx_res)
          end
        )
    end
  end
end
