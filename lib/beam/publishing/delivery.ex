defmodule Beam.Publishing.Delivery do
  @moduledoc false
  alias Beam.Publishing.AttemptPreparation
  alias Beam.Publishing.DraftPreparation
  alias Beam.Publishing.Gates
  alias Beam.Publishing.PublicationContext
  alias Beam.Publishing.Receipts
  alias Beam.Publishing.RemoteDelivery
  alias Beam.Auth
  alias Beam.Events
  alias Beam.Repo
  alias Beam.Git.CLI
  alias Beam.Git.Safety
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations

  def publish_gates(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    case repo.get(Run, run_id) do
      nil ->
        {:error, :run_not_found}

      %Run{} = run ->
        project = repo.get!(Project, run.project_id)
        {:ok, Gates.evaluate_gates(repo, run, project, now_utc, opts)}
    end
  end

  # ---------------------------------------------------------------------------
  # Local Branch Delivery (Safe Default When Remote Push Is Blocked/Unwanted)
  # ---------------------------------------------------------------------------

  def deliver_local_branch(actor, run_id, params \\ %{}, opts \\ [])
      when is_binary(run_id) and is_list(opts) do
    Auth.authorize!(actor, :deliver_local_branch, {:run, run_id})

    params = if is_map(params), do: params, else: %{}
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    cli_opts = Keyword.take(opts, [:git_bin, :timeout_ms, :env])

    scope_key = "run:#{run_id}"

    request_id =
      PublicationContext.fetch_str(params, :request_id) ||
        "local_branch_#{Validations.uuid7()}"

    slug =
      PublicationContext.fetch_str(params, :branch_slug) ||
        PublicationContext.fetch_str(params, :run_slug) ||
        "run-#{String.slice(run_id, 0, 8)}"

    payload_digest =
      Events.payload_digest(%{
        command: "deliver_local_branch",
        run_id: run_id,
        branch_slug: slug,
        expected_candidate_sha: PublicationContext.fetch_str(params, :candidate_commit_sha)
      })

    # Pre-check gates & receipt inside BEGIN IMMEDIATE
    prep_res =
      PublicationContext.run_in_immediate_tx(repo, fn ->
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
                gates = Gates.evaluate_gates(repo, run, project, now_utc, opts)

                case Gates.check_local_delivery_gates(gates, params) do
                  :ok ->
                    {:ok, {:ready, run, project, gates}}

                  {:error, reason} ->
                    PublicationContext.record_receipt!(
                      repo,
                      scope_key,
                      request_id,
                      run.id,
                      actor,
                      "deliver_local_branch",
                      payload_digest,
                      "rejected",
                      %{
                        "error" => to_string(reason)
                      }
                    )

                    {:ok, {:rejected, reason}}
                end
            end
        end
      end)

    case prep_res do
      {:ok, {:replayed, receipt}} ->
        Receipts.replay_local_branch_receipt(receipt)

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
              PublicationContext.run_in_immediate_tx(repo, fn ->
                # Re-check command_receipts atomically inside the SAME BEGIN IMMEDIATE tx
                # before appending local_branch_delivered so concurrent same-request_id
                # calls can NEVER emit duplicate events!
                case Events.check_command_receipt(scope_key, request_id, payload_digest,
                       repo: repo
                     ) do
                  {:error, :request_id_conflict} ->
                    {:error, :request_id_conflict}

                  {:replayed, existing_receipt} ->
                    {:ok, {:replayed, existing_receipt}}

                  :miss ->
                    response_map = %{
                      "run_branch" => run_ref,
                      "local_branch" => local_branch,
                      "candidate_commit_sha" => candidate_sha
                    }

                    PublicationContext.record_receipt!(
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

                    {:ok,
                     {:delivered,
                      %{
                        run_branch: run_ref,
                        local_branch: local_branch,
                        candidate_commit_sha: candidate_sha,
                        event: event,
                        replayed: false
                      }}}
                end
              end)

            case tx_res do
              {:ok, {:replayed, receipt}} ->
                Receipts.replay_local_branch_receipt(receipt)

              {:ok, {:delivered, %{event: event} = result}} ->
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

  def publish_draft_pr(actor, run_id, params \\ %{}, opts \\ [])
      when is_binary(run_id) and is_list(opts) do
    Auth.authorize!(actor, :publish_draft_pr, {:run, run_id})

    params = if is_map(params), do: params, else: %{}
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    scope_key = "run:#{run_id}"

    request_id =
      PublicationContext.fetch_str(params, :request_id) ||
        "publish_pr_#{Validations.uuid7()}"

    payload_digest =
      Events.payload_digest(%{
        command: "publish_draft_pr",
        run_id: run_id,
        target_repo: PublicationContext.fetch_str(params, :target_repo),
        target_branch:
          PublicationContext.fetch_str(params, :target_branch) ||
            PublicationContext.fetch_str(params, :head_branch),
        base_branch: PublicationContext.fetch_str(params, :base_branch),
        candidate_commit_sha: PublicationContext.fetch_str(params, :candidate_commit_sha),
        draft: Map.get(params, :draft, Map.get(params, "draft", true))
      })

    prep_res =
      PublicationContext.run_in_immediate_tx(repo, fn ->
        DraftPreparation.prepare_draft_pr_tx(
          repo,
          actor,
          run_id,
          params,
          scope_key,
          request_id,
          payload_digest,
          now_utc,
          opts
        )
      end)

    case prep_res do
      {:ok, {:replayed, receipt}} ->
        Receipts.replay_draft_pr_receipt(receipt)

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
        RemoteDelivery.execute_and_finalize_draft_pr(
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

  def publish_task_attempt(attempt_id, opts \\ []) when is_binary(attempt_id) do
    repo = Keyword.get(opts, :repo, Repo)

    PublicationContext.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        do_publish_task_attempt(repo, attempt_id, opts)
      end
    )
  end

  defp do_publish_task_attempt(repo, attempt_id, opts) do
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    prep_res =
      PublicationContext.run_in_immediate_tx(repo, fn ->
        AttemptPreparation.prepare_publish_attempt_tx(
          repo,
          attempt_id,
          now_utc,
          opts
        )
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
        RemoteDelivery.execute_and_finalize_draft_pr(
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
end
