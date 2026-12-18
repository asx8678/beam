defmodule Beam.Runs.Creation do
  @moduledoc false
  alias Beam.Runs.ActiveSlot
  alias Beam.Runs.Controls
  alias Beam.Runs.GitPins
  alias Beam.Runs.Parameters
  alias Beam.Runs.Persistence
  alias Beam.Runs.Receipts
  alias Beam.Auth
  alias Beam.Events
  alias Beam.Preflight
  alias Beam.Repo
  alias Beam.RunSupervisor
  alias Beam.Routing.RiskEngine
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Validations
  @default_credit_limit_micros 10_000_000
  @default_time_limit_sec 3_600

  def create_and_start_run(arg1, arg2, opts \\ [])

  def create_and_start_run(%Auth.Operator{} = actor, params, opts) when is_map(params) do
    do_create_and_start_run(params, actor, opts)
  end

  def create_and_start_run(params, actor, opts) when is_map(params) do
    do_create_and_start_run(params, actor, opts)
  end

  defp do_create_and_start_run(params, actor, opts) do
    Auth.authorize!(actor, :create_run, :runs)
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    start_server? = Keyword.get(opts, :start_server, true)

    Persistence.with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      project_id = Parameters.fetch_val(params, :project_id)
      mode = Parameters.fetch_str(params, :mode, "goal")
      goal = Parameters.fetch_str(params, :goal, "")

      creation_request_id =
        Parameters.fetch_str(params, :creation_request_id, nil) || Validations.uuid7()

      with {:ok, %Project{} = project} <- Persistence.fetch_project(repo, project_id),
           :ok <- Persistence.validate_mode_and_goal(mode, goal),
           scope_key = "project:#{project.id}",
           payload_digest =
             Receipts.build_creation_digest(project.id, mode, goal, params),
           :ok <-
             Receipts.precheck_receipt_before_git(
               repo,
               scope_key,
               creation_request_id,
               payload_digest
             ),
           run_id = Validations.uuid7(),
           read_only? =
             mode == "pr_review" or Parameters.fetch_bool(params, :read_only_mode),
           {:ok, git_pins} <-
             GitPins.pin_commits_outside_tx(
               project,
               run_id,
               mode,
               read_only?,
               params,
               opts
             ) do
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        now_iso = Validations.iso8601_usec(now_utc)

        time_limit_sec =
          Parameters.fetch_pos_int(params, :time_limit_sec, @default_time_limit_sec)

        credit_limit_micros =
          Parameters.fetch_non_neg_int(
            params,
            :credit_limit_micros,
            @default_credit_limit_micros
          )

        stop_bps =
          Parameters.fetch_int_in_range(
            params,
            :credit_stop_threshold_bps,
            9000,
            1000,
            10_000
          )

        env_digest =
          Parameters.fetch_str(params, :environment_digest, nil) ||
            Keyword.get(opts, :environment_digest) ||
            Preflight.run(broadcast: false).environment_digest

        risk_eval =
          RiskEngine.classify(project, %{
            goal: goal,
            paths: Parameters.fetch_list(params, :paths),
            affected_systems: Parameters.fetch_list(params, :affected_systems),
            proposed_risk: Parameters.fetch_val(params, :risk_category)
          })

        data_sources = Parameters.fetch_list(params, :data_sources)

        effort_policy =
          Parameters.fetch_str(
            params,
            :effort_fallback_policy,
            project.effort_fallback_policy || "block_and_ask"
          )

        owner_token = Keyword.get_lazy(opts, :boot_id, &Validations.uuid7/0)

        tx_res =
          Persistence.run_in_immediate_tx(repo, fn ->
            case Events.check_command_receipt(scope_key, creation_request_id, payload_digest,
                   repo: repo
                 ) do
              {:replayed, receipt} ->
                Receipts.load_replayed_run(repo, receipt)

              {:error, :request_id_conflict} ->
                {:error, :request_id_conflict}

              :miss ->
                case ActiveSlot.check_active_slot_free(repo) do
                  {:error, :active_run_already_in_progress} ->
                    {:error, :active_run_already_in_progress}

                  :ok ->
                    run_attrs = %{
                      id: run_id,
                      project_id: project.id,
                      mode: mode,
                      goal: String.trim(goal),
                      pr_url: Parameters.fetch_val(params, :pr_url),
                      pr_ref: Parameters.fetch_val(params, :pr_ref),
                      read_only_mode: read_only?,
                      base_commit_sha: git_pins.base_commit_sha,
                      head_commit_sha: git_pins.head_commit_sha,
                      candidate_commit_sha: nil,
                      run_branch: git_pins.run_branch,
                      environment_digest: env_digest,
                      data_sources_json: Jason.encode!(data_sources),
                      status: "running",
                      risk_category: risk_eval.risk_category,
                      risk_reason: risk_eval.reason_summary,
                      active_planner: "haiku_5_5",
                      requested_effort: "default",
                      active_effort: "default",
                      effort_fallback_policy: effort_policy,
                      current_plan_revision: 0,
                      opus_turn_allowance: risk_eval.opus_turn_allowance,
                      opus_turns_reserved: 0,
                      opus_turns_spent: 0,
                      opus_final_review_required: risk_eval.opus_final_review_required,
                      credit_limit_micros: credit_limit_micros,
                      credit_stop_threshold_bps: stop_bps,
                      credits_estimated_outstanding_micros: 0,
                      credits_reported_total_micros: 0,
                      metering_delayed: false,
                      time_limit_sec: time_limit_sec,
                      deadline_at: DateTime.add(now_utc, time_limit_sec, :second),
                      policy_version_snapshot: project.policy_version,
                      pause_new_work: false,
                      last_event_seq: 0,
                      started_at: now_utc
                    }

                    with {:ok, %Run{} = run} <-
                           %Run{} |> Run.changeset(run_attrs) |> repo.insert(),
                         :ok <-
                           ActiveSlot.claim_active_run_slot!(
                             repo,
                             run.id,
                             owner_token,
                             now_iso
                           ) do
                      if is_binary(git_pins.mirror_path) and
                           project.local_mirror_path != git_pins.mirror_path do
                        repo.query!(
                          "UPDATE projects SET local_mirror_path = ?1, updated_at = ?2 WHERE id = ?3",
                          [git_pins.mirror_path, now_iso, project.id]
                        )
                      end

                      {:ok, _receipt} =
                        Events.record_command_receipt(
                          scope_key,
                          creation_request_id,
                          "create_and_start_run",
                          %{run_id: run.id},
                          repo: repo,
                          run_id: run.id,
                          actor: actor.id,
                          payload_digest: payload_digest
                        )

                      ev1 =
                        Events.append_event!(
                          run.id,
                          %{
                            event_type: "run_created",
                            entity_type: "run",
                            entity_id: run.id,
                            actor: actor.id,
                            occurred_at: now_utc,
                            payload: %{
                              project_id: project.id,
                              mode: mode,
                              read_only_mode: read_only?,
                              base_commit_sha: run.base_commit_sha,
                              head_commit_sha: run.head_commit_sha,
                              run_branch: run.run_branch,
                              risk_category: run.risk_category,
                              opus_turn_allowance: run.opus_turn_allowance
                            }
                          },
                          repo: repo
                        )

                      ev2 =
                        Events.append_event!(
                          run.id,
                          %{
                            event_type: "run_started",
                            entity_type: "run",
                            entity_id: run.id,
                            actor: actor.id,
                            occurred_at: now_utc,
                            payload: %{status: "running"}
                          },
                          repo: repo
                        )

                      {:ok, {:created, repo.get!(Run, run.id), [ev1, ev2]}}
                    end
                end
            end
          end)

        case tx_res do
          {:ok, {:replayed, existing_run}} ->
            {:ok, existing_run}

          {:ok, {:created, run, events}} ->
            # Initialize refs/beam/runs/<id> ONLY AFTER active_run_slot & DB commit succeed
            case GitPins.maybe_init_run_branch_after_claim(git_pins, run, opts) do
              :ok ->
                Persistence.maybe_broadcast(repo, broadcast?, events)

                if start_server? and Process.whereis(RunSupervisor) != nil do
                  run_server_opts =
                    Keyword.get(opts, :run_server_opts, [])
                    |> Keyword.put_new(:repo, repo)
                    |> Parameters.maybe_put_kw(
                      :dynamic_repo,
                      Keyword.get(opts, :dynamic_repo)
                    )

                  _ = RunSupervisor.ensure_started(run.id, run_server_opts)
                end

                {:ok, run}

              {:error, branch_err} ->
                _ =
                  Controls.transition_orchestrator_status(run.id, "cancelled",
                    repo: repo,
                    dynamic_repo: Keyword.get(opts, :dynamic_repo),
                    broadcast: false,
                    stop_server: false,
                    reason: "init_run_branch_failed: #{inspect(branch_err)}"
                  )

                {:error, branch_err}
            end

          {:error, reason} ->
            {:error, reason}
        end
      else
        {:replayed_early, existing_run} ->
          {:ok, existing_run}

        {:error, reason} ->
          {:error, reason}
      end
    end)
  end
end
