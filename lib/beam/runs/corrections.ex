defmodule Beam.Runs.Corrections do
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
  alias Beam.Sandbox.Runner, as: SandboxRunner
  alias Beam.Schemas.PlanRevision
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.Validations
  alias Beam.Workflow.RevisionEngine
  @terminal_statuses Run.terminal_statuses()

  # ---------------------------------------------------------------------------
  # 1. Create & Start Run (One-Active-Run Lock + creation_request_id Dedup)
  # ---------------------------------------------------------------------------

  def queue_correction(arg1, arg2, arg3, opts \\ [])

  def queue_correction(%Auth.Operator{} = actor, run_id, params, opts)
      when is_binary(run_id) and is_map(params) do
    do_queue_correction(run_id, params, actor, opts)
  end

  def queue_correction(run_id, params, actor, opts)
      when is_binary(run_id) and is_map(params) do
    do_queue_correction(run_id, params, actor, opts)
  end

  defp do_queue_correction(run_id, params, actor, opts) do
    Auth.authorize!(actor, :queue_correction, {:run, run_id})
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    request_id = Parameters.fetch_str(params, :request_id, nil)

    note =
      Parameters.fetch_str(params, :note, nil) ||
        Parameters.fetch_str(params, :reason, nil) ||
        Parameters.fetch_str(params, :message, "")

    Persistence.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

      case repo.get(Run, run_id) do
        nil ->
          {:error, :run_not_found}

        %Run{status: status} when status in @terminal_statuses ->
          {:error, {:run_already_terminal, status}}

        %Run{} = run ->
          based_on =
            Parameters.fetch_val(params, :based_on_revision) ||
              run.current_plan_revision

          if Map.has_key?(params, :operations) or Map.has_key?(params, "operations") or
               Map.has_key?(params, :tasks) or Map.has_key?(params, "tasks") do
            clean_proposal =
              params
              |> Map.drop([:request_id, "request_id"])
              |> Map.put("based_on_revision", based_on)

            proposal_payload = %{
              command: "queue_correction_proposal",
              run_id: run_id,
              based_on_revision: based_on,
              proposal: clean_proposal
            }

            apply_correction_proposal_with_receipt(
              repo,
              run,
              based_on,
              request_id,
              proposal_payload,
              clean_proposal,
              actor,
              broadcast?,
              opts
            )
          else
            payload = %{
              command: "queue_correction",
              run_id: run_id,
              based_on_revision: based_on,
              note: note
            }

            tx_res =
              Persistence.run_in_immediate_tx(repo, fn ->
                with :ok <-
                       Receipts.check_optional_receipt(
                         repo,
                         "run:#{run_id}",
                         request_id,
                         payload
                       ) do
                  latest_run = repo.get!(Run, run_id)

                  if based_on != latest_run.current_plan_revision do
                    {:error,
                     {:stale_plan_revision,
                      %{expected: latest_run.current_plan_revision, provided: based_on}}}
                  else
                    Receipts.record_optional_receipt!(
                      repo,
                      "run:#{run_id}",
                      request_id,
                      "queue_correction",
                      payload,
                      %{queued: true, based_on_revision: based_on},
                      run_id,
                      actor.id
                    )

                    ev =
                      Events.append_event!(
                        run_id,
                        %{
                          event_type: "correction_queued",
                          entity_type: "run",
                          entity_id: run_id,
                          actor: actor.id,
                          occurred_at: now_utc,
                          payload: %{based_on_revision: based_on, note: Redactor.redact(note)}
                        },
                        repo: repo
                      )

                    {:ok, {:queued, ev}}
                  end
                end
              end)

            case tx_res do
              {:ok, {:replayed, _}} ->
                {:ok, %{queued: true, replayed: true, based_on_revision: based_on}}

              {:ok, {:queued, ev}} ->
                Persistence.maybe_broadcast(repo, broadcast?, [ev])
                _ = RunServer.queue_correction(run_id, %{based_on_revision: based_on, note: note})
                {:ok, %{queued: true, based_on_revision: based_on, event: ev}}

              {:error, reason} ->
                {:error, reason}
            end
          end
      end
    end)
  end

  defp apply_correction_proposal_with_receipt(
         repo,
         run,
         based_on,
         request_id,
         payload,
         clean_proposal,
         actor,
         broadcast?,
         opts
       ) do
    run_id = run.id
    scope_key = "run:#{run_id}"
    digest = Events.payload_digest(payload)

    precheck =
      if is_binary(request_id) and request_id != "" do
        Events.check_command_receipt(scope_key, request_id, digest, repo: repo)
      else
        :miss
      end

    case precheck do
      {:error, :request_id_conflict} ->
        {:error, :request_id_conflict}

      {:replayed, receipt} ->
        load_replayed_correction(repo, receipt)

      :miss when based_on != run.current_plan_revision ->
        {:error,
         {:stale_plan_revision, %{expected: run.current_plan_revision, provided: based_on}}}

      :miss ->
        # Probe Sandbox capabilities outside tx if needed
        caps =
          Keyword.get(opts, :runner_capabilities) ||
            safe_probe_caps_outside_tx(clean_proposal, opts)

        tx_res =
          Persistence.run_in_immediate_tx(repo, fn ->
            with :ok <-
                   Receipts.check_optional_receipt(repo, scope_key, request_id, payload) do
              latest_run = repo.get!(Run, run_id)

              if based_on != latest_run.current_plan_revision do
                {:error,
                 {:stale_plan_revision,
                  %{expected: latest_run.current_plan_revision, provided: based_on}}}
              else
                case RevisionEngine.apply_proposal(
                       run_id,
                       clean_proposal,
                       repo: repo,
                       dynamic_repo: Keyword.get(opts, :dynamic_repo),
                       kind: "user_correction",
                       planner_model: "operator",
                       planner_effort: "default",
                       actor: actor.id,
                       broadcast: false,
                       runner_capabilities: caps
                     ) do
                  {:ok, rev_result} ->
                    Receipts.record_optional_receipt!(
                      repo,
                      scope_key,
                      request_id,
                      "queue_correction_proposal",
                      payload,
                      %{
                        run_id: run_id,
                        plan_revision_id: rev_result.plan_revision.id,
                        revision_number: rev_result.revision_number
                      },
                      run_id,
                      actor.id
                    )

                    {:ok, {:applied, rev_result}}

                  {:error, err} ->
                    {:error, err}
                end
              end
            end
          end)

        case tx_res do
          {:ok, {:replayed, receipt}} ->
            load_replayed_correction(repo, receipt)

          {:ok, {:applied, rev_result}} ->
            Persistence.maybe_broadcast(repo, broadcast?, rev_result.events || [])
            Enum.each(rev_result.cancelled_attempt_ids || [], &Beam.Workers.WorkerServer.cancel/1)
            RunServer.kick(run_id)
            {:ok, rev_result}

          {:error, reason} ->
            {:error, reason}
        end
    end
  end

  defp load_replayed_correction(repo, receipt) do
    case Events.decode_receipt_response(receipt) do
      {:ok, %{"plan_revision_id" => rev_id, "revision_number" => rev_num}} ->
        rev = repo.get(PlanRevision, rev_id)

        tasks =
          if rev do
            Task
            |> where([t], t.plan_revision_id == ^rev.id)
            |> order_by([t], asc: t.inserted_at)
            |> repo.all()
          else
            []
          end

        {:ok, %{plan_revision: rev, revision_number: rev_num, tasks: tasks, replayed: true}}

      _ ->
        {:ok, %{replayed: true}}
    end
  end

  defp safe_probe_caps_outside_tx(proposal, opts) do
    ops = Map.get(proposal, "operations") || Map.get(proposal, :operations) || []

    needs_probe? =
      is_list(ops) and
        Enum.any?(ops, fn op ->
          is_map(op) and (op["op"] || op[:op]) in ["request_verification", "request_test_access"]
        end)

    if needs_probe? do
      try do
        SandboxRunner.capabilities(Keyword.get(opts, :runner_opts, []))
      rescue
        _ -> nil
      catch
        :exit, _ -> nil
      end
    else
      nil
    end
  end
end
