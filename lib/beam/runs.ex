defmodule Beam.Runs do
  @moduledoc """
  Server-authorized Runs domain context (`IMPLEMENTATION_PLAN.md` §2.2, §2.3, M2).

  Responsibilities:
  - Re-verifies operator authorization (`Beam.Auth.authorize!/3`) on every
    mutating command.
  - Enforces the single-machine one-active-run baseline by atomically acquiring
    `resource_locks` row `'active_run_slot'` inside `create_and_start_run/3`
    (rejecting concurrent active runs with `{:error, :active_run_already_in_progress}`
    while replaying matching `creation_request_id` idempotently; releasing
    `'active_run_slot'` atomically upon terminal transitions
    `'completed' | 'failed' | 'cancelled'`).
  - Pins immutable Git base/head commit SHAs via `Beam.Git.Mirror` strictly
    outside SQLite transactions.
  - Provides authoritative snapshot + reconnect catch-up queries for LiveView.
  """

  import Ecto.Query

  alias Beam.{Auth, Budget, Events, Preflight, Redactor, Repo, RunSupervisor}
  alias Beam.Git.Mirror
  alias Beam.Routing.RiskEngine
  alias Beam.Runs.RunServer
  alias Beam.Sandbox.Policy, as: SandboxPolicy

  alias Beam.Schemas.{
    EvidenceItem,
    ExternalAction,
    PendingDecision,
    PlanRevision,
    Project,
    Run,
    RunEvent,
    Task,
    TaskAttempt,
    TaskDependency,
    Validations
  }

  alias Beam.Workflow.RevisionEngine

  @default_credit_limit_micros 10_000_000
  @default_time_limit_sec 3_600
  @active_statuses Run.active_statuses()
  @terminal_statuses Run.terminal_statuses()

  # ---------------------------------------------------------------------------
  # 1. Create & Start Run (One-Active-Run Lock + creation_request_id Dedup)
  # ---------------------------------------------------------------------------

  @doc """
  Creates and starts a new orchestrator run after verifying `operator`
  authorization, pinning immutable Git base/head commit SHAs outside SQLite,
  deduplicating by `creation_request_id`, and atomically acquiring
  `resource_locks` row `'active_run_slot'`.

  Accepts either `(params, operator, opts)` or `(operator, params, opts)`.

  Returns:
  - `{:ok, %Run{}}` (newly created OR idempotently replayed for identical `creation_request_id`)
  - `{:error, :active_run_already_in_progress}`
  - `{:error, :request_id_conflict}`
  - `{:error, term()}`
  """
  @spec create_and_start_run(map() | Auth.Operator.t(), Auth.Operator.t() | map(), keyword()) ::
          {:ok, Run.t()} | {:error, term()}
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

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      project_id = fetch_val(params, :project_id)
      mode = fetch_str(params, :mode, "goal")
      goal = fetch_str(params, :goal, "")
      creation_request_id = fetch_str(params, :creation_request_id, nil) || Validations.uuid7()

      with {:ok, %Project{} = project} <- fetch_project(repo, project_id),
           :ok <- validate_mode_and_goal(mode, goal),
           scope_key = "project:#{project.id}",
           payload_digest = build_creation_digest(project.id, mode, goal, params),
           :ok <- precheck_receipt_before_git(repo, scope_key, creation_request_id, payload_digest),
           run_id = Validations.uuid7(),
           read_only? = mode == "pr_review" or fetch_bool(params, :read_only_mode),
           {:ok, git_pins} <- pin_commits_outside_tx(project, run_id, mode, read_only?, params, opts) do
        now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
        now_iso = Validations.iso8601_usec(now_utc)
        time_limit_sec = fetch_pos_int(params, :time_limit_sec, @default_time_limit_sec)
        credit_limit_micros = fetch_non_neg_int(params, :credit_limit_micros, @default_credit_limit_micros)
        stop_bps = fetch_int_in_range(params, :credit_stop_threshold_bps, 9000, 1000, 10_000)

        env_digest =
          fetch_str(params, :environment_digest, nil) ||
            Keyword.get(opts, :environment_digest) ||
            Preflight.run(broadcast: false).environment_digest

        risk_eval =
          RiskEngine.classify(project, %{
            goal: goal,
            paths: fetch_list(params, :paths),
            affected_systems: fetch_list(params, :affected_systems),
            proposed_risk: fetch_val(params, :risk_category)
          })

        data_sources = fetch_list(params, :data_sources)
        effort_policy = fetch_str(params, :effort_fallback_policy, project.effort_fallback_policy || "block_and_ask")
        owner_token = Keyword.get_lazy(opts, :boot_id, &Validations.uuid7/0)

        tx_res =
          run_in_immediate_tx(repo, fn ->
            case Events.check_command_receipt(scope_key, creation_request_id, payload_digest, repo: repo) do
              {:replayed, receipt} ->
                load_replayed_run(repo, receipt)

              {:error, :request_id_conflict} ->
                {:error, :request_id_conflict}

              :miss ->
                case check_active_slot_free(repo) do
                  {:error, :active_run_already_in_progress} ->
                    {:error, :active_run_already_in_progress}

                  :ok ->
                    run_attrs = %{
                      id: run_id,
                      project_id: project.id,
                      mode: mode,
                      goal: String.trim(goal),
                      pr_url: fetch_val(params, :pr_url),
                      pr_ref: fetch_val(params, :pr_ref),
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

                    with {:ok, %Run{} = run} <- %Run{} |> Run.changeset(run_attrs) |> repo.insert(),
                         :ok <- claim_active_run_slot!(repo, run.id, owner_token, now_iso) do
                      if is_binary(git_pins.mirror_path) and project.local_mirror_path != git_pins.mirror_path do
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
            maybe_broadcast(repo, broadcast?, events)

            if start_server? and Process.whereis(RunSupervisor) != nil do
              run_server_opts =
                Keyword.get(opts, :run_server_opts, [])
                |> Keyword.put_new(:repo, repo)
                |> maybe_put_kw(:dynamic_repo, Keyword.get(opts, :dynamic_repo))

              _ = RunSupervisor.ensure_started(run.id, run_server_opts)
            end

            {:ok, run}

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

  # ---------------------------------------------------------------------------
  # 2. Queries & LiveView Reconnect Catch-Up Snapshots
  # ---------------------------------------------------------------------------

  @doc "Fetches a run by ID, returning `nil` if not found."
  @spec get_run(String.t(), keyword()) :: Run.t() | nil
  def get_run(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn -> repo.get(Run, run_id) end)
  end

  @doc "Fetches a run by ID, raising `Ecto.NoResultsError` if absent."
  @spec get_run!(String.t(), keyword()) :: Run.t()
  def get_run!(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn -> repo.get!(Run, run_id) end)
  end

  @doc """
  Loads the complete authoritative persisted state for `run_id` directly from
  SQLite (`run`, `project`, `tasks`, `dependencies`, `attempts`, `evidence_items`,
  `pending_decisions`, `plan_revisions`, `external_actions`, `budget_summary`,
  recent `events`, and `last_event_seq`).
  """
  @spec get_run_state(String.t(), keyword()) :: {:ok, map()} | {:error, :run_not_found}
  def get_run_state(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      case repo.get(Run, run_id) do
        nil ->
          {:error, :run_not_found}

        %Run{} = run ->
          project = repo.get!(Project, run.project_id)

          tasks =
            Task
            |> where([t], t.run_id == ^run_id)
            |> order_by([t], asc: t.priority, asc: t.inserted_at)
            |> repo.all()

          dependencies =
            TaskDependency
            |> where([d], d.run_id == ^run_id)
            |> repo.all()

          attempts =
            TaskAttempt
            |> where([a], a.run_id == ^run_id)
            |> order_by([a], asc: a.started_at)
            |> repo.all()

          evidence_items =
            EvidenceItem
            |> where([e], e.run_id == ^run_id)
            |> order_by([e], asc: e.created_at)
            |> repo.all()

          pending_decisions =
            PendingDecision
            |> where([d], d.run_id == ^run_id)
            |> order_by([d], desc: d.inserted_at)
            |> repo.all()

          plan_revisions =
            PlanRevision
            |> where([p], p.run_id == ^run_id)
            |> order_by([p], asc: p.created_at)
            |> repo.all()

          external_actions =
            ExternalAction
            |> where([ea], ea.run_id == ^run_id)
            |> order_by([ea], desc: ea.inserted_at)
            |> repo.all()

          events =
            RunEvent
            |> where([e], e.run_id == ^run_id)
            |> order_by([e], asc: e.seq)
            |> limit(^Keyword.get(opts, :event_limit, 200))
            |> repo.all()

          {:ok, budget_summary} = Budget.summary(run_id, repo: repo)

          {:ok,
           %{
             run: run,
             project: project,
             tasks: tasks,
             dependencies: dependencies,
             attempts: attempts,
             evidence_items: evidence_items,
             pending_decisions: pending_decisions,
             plan_revisions: plan_revisions,
             external_actions: external_actions,
             budget_summary: budget_summary,
             events: events,
             last_event_seq: run.last_event_seq
           }}
      end
    end)
  end

  @doc """
  Returns `{:ok, {snapshot, snapshot_seq}}` for LiveView initial mount and
  reconnect catch-up (`IMPLEMENTATION_PLAN.md` §2.3).
  """
  @spec get_run_snapshot(String.t(), keyword()) ::
          {:ok, {map(), non_neg_integer()}} | {:error, :run_not_found}
  def get_run_snapshot(run_id, opts \\ []) when is_binary(run_id) do
    case get_run_state(run_id, opts) do
      {:ok, snapshot} -> {:ok, {snapshot, snapshot.last_event_seq}}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc "Delegates to `Beam.Events.list_events_since/4` for missed-event catch-up."
  @spec list_events_since(String.t(), non_neg_integer(), pos_integer(), keyword()) :: [RunEvent.t()]
  def list_events_since(run_id, after_seq \\ 0, limit \\ 200, opts \\ []) do
    Events.list_events_since(run_id, after_seq, limit, opts)
  end

  @doc """
  Lists runs ordered newest-first with optional filters (`:project_id`, `:status`,
  `:risk_category`, `:mode`, `:limit`).
  """
  @spec list_runs(keyword()) :: [Run.t()]
  def list_runs(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      Run
      |> maybe_filter_eq(:project_id, Keyword.get(opts, :project_id))
      |> maybe_filter_eq(:status, Keyword.get(opts, :status))
      |> maybe_filter_eq(:risk_category, Keyword.get(opts, :risk_category))
      |> maybe_filter_eq(:mode, Keyword.get(opts, :mode))
      |> order_by([r], desc: r.inserted_at)
      |> maybe_limit(Keyword.get(opts, :limit))
      |> repo.all()
    end)
  end

  @doc """
  Returns the currently active (non-terminal) run holding `'active_run_slot'`
  or having an active status, or `nil` when idle.
  """
  @spec get_active_run(keyword()) :: Run.t() | nil
  def get_active_run(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      case repo.query("SELECT owner_run_id FROM resource_locks WHERE lock_name = 'active_run_slot'", []) do
        {:ok, %{rows: [[owner_id]]}} when is_binary(owner_id) ->
          case repo.get(Run, owner_id) do
            %Run{status: status} = run when status in @active_statuses -> run
            _ -> find_any_active_run(repo)
          end

        _ ->
          find_any_active_run(repo)
      end
    end)
  end

  # ---------------------------------------------------------------------------
  # 3. Server-Authorized Lifecycle Controls (Pause, Resume, Cancel, Complete)
  # ---------------------------------------------------------------------------

  @doc """
  Pauses new task claims on `run_id` while letting in-flight workers finish.
  Accepts `(run_id, actor, opts)` or `(run_id, params, actor, opts)` or `(actor, run_id, params, opts)`.
  """
  def pause_run(run_id, arg2, arg3 \\ [])

  def pause_run(%Auth.Operator{} = actor, run_id, params) when is_binary(run_id) and is_map(params) do
    pause_run(run_id, params, actor, [])
  end

  def pause_run(run_id, params, actor) when is_binary(run_id) and is_map(params) and not is_list(actor) do
    pause_run(run_id, params, actor, [])
  end

  def pause_run(run_id, actor, opts) when is_binary(run_id) and is_list(opts) do
    pause_run(run_id, %{}, actor, opts)
  end

  def pause_run(%Auth.Operator{} = actor, run_id, params, opts)
      when is_binary(run_id) and is_map(params) and is_list(opts) do
    pause_run(run_id, params, actor, opts)
  end

  def pause_run(run_id, params, actor, opts) when is_binary(run_id) and is_map(params) and is_list(opts) do
    Auth.authorize!(actor, :pause_run, {:run, run_id})
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    request_id = fetch_str(params, :request_id, nil)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)

      tx_res =
        run_in_immediate_tx(repo, fn ->
          with :ok <- check_optional_receipt(repo, "run:#{run_id}", request_id, %{command: "pause_run", run_id: run_id}) do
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
                record_optional_receipt!(repo, "run:#{run_id}", request_id, "pause_run", %{command: "pause_run", run_id: run_id}, %{run_id: run.id, status: "paused"}, run.id, actor.id)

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
          maybe_broadcast(repo, broadcast?, events)
          RunServer.pause(run_id)
          {:ok, run}

        {:error, reason} ->
          {:error, reason}
      end
    end)
  end

  @doc """
  Resumes new task claims on a paused run and kicks `RunServer`.
  """
  def resume_run(run_id, arg2, arg3 \\ [])

  def resume_run(%Auth.Operator{} = actor, run_id, params) when is_binary(run_id) and is_map(params) do
    resume_run(run_id, params, actor, [])
  end

  def resume_run(run_id, params, actor) when is_binary(run_id) and is_map(params) and not is_list(actor) do
    resume_run(run_id, params, actor, [])
  end

  def resume_run(run_id, actor, opts) when is_binary(run_id) and is_list(opts) do
    resume_run(run_id, %{}, actor, opts)
  end

  def resume_run(%Auth.Operator{} = actor, run_id, params, opts)
      when is_binary(run_id) and is_map(params) and is_list(opts) do
    resume_run(run_id, params, actor, opts)
  end

  def resume_run(run_id, params, actor, opts) when is_binary(run_id) and is_map(params) and is_list(opts) do
    Auth.authorize!(actor, :resume_run, {:run, run_id})
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    request_id = fetch_str(params, :request_id, nil)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)

      tx_res =
        run_in_immediate_tx(repo, fn ->
          with :ok <- check_optional_receipt(repo, "run:#{run_id}", request_id, %{command: "resume_run", run_id: run_id}) do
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
                record_optional_receipt!(repo, "run:#{run_id}", request_id, "resume_run", %{command: "resume_run", run_id: run_id}, %{run_id: run.id, status: "running"}, run.id, actor.id)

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
          maybe_broadcast(repo, broadcast?, events)
          RunServer.resume(run_id)
          {:ok, run}

        {:error, reason} ->
          {:error, reason}
      end
    end)
  end

  @doc """
  Cancels a run, releases `'active_run_slot'` atomically, cancels pending
  tasks, and stops active workers.
  """
  def cancel_run(run_id, arg2, arg3 \\ [])

  def cancel_run(%Auth.Operator{} = actor, run_id, params) when is_binary(run_id) and is_map(params) do
    cancel_run(run_id, params, actor, [])
  end

  def cancel_run(run_id, params, actor) when is_binary(run_id) and is_map(params) and not is_list(actor) do
    cancel_run(run_id, params, actor, [])
  end

  def cancel_run(run_id, actor, opts) when is_binary(run_id) and is_list(opts) do
    cancel_run(run_id, %{}, actor, opts)
  end

  def cancel_run(%Auth.Operator{} = actor, run_id, params, opts)
      when is_binary(run_id) and is_map(params) and is_list(opts) do
    cancel_run(run_id, params, actor, opts)
  end

  def cancel_run(run_id, params, actor, opts) when is_binary(run_id) and is_map(params) and is_list(opts) do
    Auth.authorize!(actor, :cancel_run, {:run, run_id})
    transition_terminal_run(run_id, "cancelled", "run_cancelled", params, actor, opts)
  end

  @doc """
  Transitions `run_id` to terminal status (`"completed"` by default, or
  `"failed"` via `params[:status]`), stamps `completed_at`, and atomically
  releases `'active_run_slot'` so a subsequent run can be created.
  """
  def complete_run(run_id, arg2, arg3 \\ [])

  def complete_run(%Auth.Operator{} = actor, run_id, params) when is_binary(run_id) and is_map(params) do
    complete_run(run_id, params, actor, [])
  end

  def complete_run(run_id, params, actor) when is_binary(run_id) and is_map(params) and not is_list(actor) do
    complete_run(run_id, params, actor, [])
  end

  def complete_run(run_id, actor, opts) when is_binary(run_id) and is_list(opts) do
    complete_run(run_id, %{}, actor, opts)
  end

  def complete_run(%Auth.Operator{} = actor, run_id, params, opts)
      when is_binary(run_id) and is_map(params) and is_list(opts) do
    complete_run(run_id, params, actor, opts)
  end

  def complete_run(run_id, params, actor, opts) when is_binary(run_id) and is_map(params) and is_list(opts) do
    Auth.authorize!(actor, :complete_run, {:run, run_id})
    target_status = if fetch_str(params, :status, "completed") == "failed", do: "failed", else: "completed"
    event_type = if target_status == "failed", do: "run_failed", else: "run_completed"
    transition_terminal_run(run_id, target_status, event_type, params, actor, opts)
  end

  defp transition_terminal_run(run_id, target_status, event_type, params, actor, opts) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    request_id = fetch_str(params, :request_id, nil)
    reason = fetch_str(params, :reason, nil)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)
      payload = %{command: event_type, run_id: run_id, status: target_status}

      tx_res =
        run_in_immediate_tx(repo, fn ->
          with :ok <- check_optional_receipt(repo, "run:#{run_id}", request_id, payload) do
            case repo.get(Run, run_id) do
              nil ->
                {:error, :run_not_found}

              %Run{status: ^target_status} = existing ->
                release_active_run_slot!(repo, run_id)
                {:ok, {:updated, existing, []}}

              %Run{} = run ->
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

                if target_status == "cancelled" do
                  repo.query!(
                    """
                    UPDATE tasks
                    SET status = 'cancelled',
                        active_attempt_id = NULL,
                        updated_at = ?1
                    WHERE run_id = ?2 AND status IN ('pending', 'ready', 'claimed', 'running', 'awaiting_approval')
                    """,
                    [now_iso, run.id]
                  )

                  repo.query!(
                    "UPDATE task_write_reservations SET is_active = 0, updated_at = ?1 WHERE run_id = ?2",
                    [now_iso, run.id]
                  )

                  repo.query!(
                    "UPDATE pending_decisions SET status = 'invalidated', updated_at = ?1 WHERE run_id = ?2 AND status = 'pending'",
                    [now_iso, run.id]
                  )
                end

                release_active_run_slot!(repo, run.id)

                updated = repo.get!(Run, run.id)
                record_optional_receipt!(repo, "run:#{run_id}", request_id, event_type, payload, %{run_id: run.id, status: target_status}, run.id, actor.id)

                ev =
                  Events.append_event!(
                    run.id,
                    %{
                      event_type: event_type,
                      entity_type: "run",
                      entity_id: run.id,
                      actor: actor.id,
                      occurred_at: now_utc,
                      payload: %{previous_status: run.status, status: target_status, reason: reason}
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
          maybe_broadcast(repo, broadcast?, events)
          if target_status == "cancelled", do: RunServer.cancel(run_id)
          {:ok, run}

        {:error, err} ->
          {:error, err}
      end
    end)
  end

  # ---------------------------------------------------------------------------
  # 4. Corrections, Snapshot Attachment & Historical Check Rerun
  # ---------------------------------------------------------------------------

  @doc """
  Queues or applies an operator correction bound to `run.current_plan_revision`.
  Supports `(run_id, params, actor, opts)` or `(actor, run_id, params, opts)`.
  """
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
    request_id = fetch_str(params, :request_id, nil)
    note = fetch_str(params, :note, nil) || fetch_str(params, :reason, nil) || fetch_str(params, :message, "")

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

      case repo.get(Run, run_id) do
        nil ->
          {:error, :run_not_found}

        %Run{status: status} when status in @terminal_statuses ->
          {:error, {:run_already_terminal, status}}

        %Run{} = run ->
          based_on = fetch_val(params, :based_on_revision) || run.current_plan_revision

          cond do
            based_on != run.current_plan_revision ->
              {:error, {:stale_plan_revision, %{expected: run.current_plan_revision, provided: based_on}}}

            Map.has_key?(params, :operations) or Map.has_key?(params, "operations") or
                Map.has_key?(params, :tasks) or Map.has_key?(params, "tasks") ->
              RevisionEngine.apply_proposal(
                run_id,
                Map.put(params, "based_on_revision", based_on),
                repo: repo,
                dynamic_repo: Keyword.get(opts, :dynamic_repo),
                kind: "user_correction",
                planner_model: "operator",
                planner_effort: "default",
                actor: actor.id,
                broadcast: broadcast?
              )

            true ->
              payload = %{command: "queue_correction", run_id: run_id, based_on_revision: based_on, note: note}

              tx_res =
                run_in_immediate_tx(repo, fn ->
                  with :ok <- check_optional_receipt(repo, "run:#{run_id}", request_id, payload) do
                    record_optional_receipt!(repo, "run:#{run_id}", request_id, "queue_correction", payload, %{queued: true, based_on_revision: based_on}, run_id, actor.id)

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
                end)

              case tx_res do
                {:ok, {:replayed, _}} ->
                  {:ok, %{queued: true, replayed: true, based_on_revision: based_on}}

                {:ok, {:queued, ev}} ->
                  maybe_broadcast(repo, broadcast?, [ev])
                  _ = RunServer.queue_correction(run_id, %{based_on_revision: based_on, note: note})
                  {:ok, %{queued: true, based_on_revision: based_on, event: ev}}

                {:error, reason} ->
                  {:error, reason}
              end
          end
      end
    end)
  end

  @doc """
  Attaches a sanitized local snapshot/data source reference to `run.data_sources_json`,
  proactively invalidating stale `'pending'` run-scoped decisions bound to old inputs.
  """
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
    request_id = fetch_str(snapshot, :request_id, nil)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
      now_iso = Validations.iso8601_usec(now_utc)
      clean_entry = snapshot |> Map.drop([:request_id, "request_id"]) |> Redactor.redact()
      payload = %{command: "attach_snapshot", run_id: run_id, snapshot: clean_entry}

      tx_res =
        run_in_immediate_tx(repo, fn ->
          with :ok <- check_optional_receipt(repo, "run:#{run_id}", request_id, payload) do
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

                # Invalidate run-scoped pending decisions whose inputs_digest drifted
                repo.query!(
                  """
                  UPDATE pending_decisions
                  SET status = 'invalidated', updated_at = ?1
                  WHERE run_id = ?2 AND task_id IS NULL AND status = 'pending' AND inputs_digest != ?3
                  """,
                  [now_iso, run.id, new_inputs_digest]
                )

                updated = repo.get!(Run, run.id)
                record_optional_receipt!(repo, "run:#{run_id}", request_id, "attach_snapshot", payload, %{run_id: run.id, inputs_digest: new_inputs_digest}, run.id, actor.id)

                ev =
                  Events.append_event!(
                    run.id,
                    %{
                      event_type: "snapshot_attached",
                      entity_type: "run",
                      entity_id: run.id,
                      actor: actor.id,
                      occurred_at: now_utc,
                      payload: %{snapshot: clean_entry, inputs_digest: new_inputs_digest}
                    },
                    repo: repo
                  )

                {:ok, {:updated, updated, [ev]}}
            end
          end
        end)

      case tx_res do
        {:ok, {:replayed, _}} ->
          {:ok, repo.get!(Run, run_id)}

        {:ok, {:updated, run, events}} ->
          maybe_broadcast(repo, broadcast?, events)
          {:ok, run}

        {:error, reason} ->
          {:error, reason}
      end
    end)
  end

  @doc """
  Launches a fresh tracked verification run for selected registered checks
  against original pinned inputs or newer named snapshots from a historical run
  WITHOUT mutating the historical run record (`IMPLEMENTATION_PLAN.md` §6, M7).
  """
  def rerun_checks(arg1, arg2, arg3, opts \\ [])

  def rerun_checks(%Auth.Operator{} = actor, historical_run_id, params, opts)
      when is_binary(historical_run_id) and is_map(params) do
    do_rerun_checks(historical_run_id, params, actor, opts)
  end

  def rerun_checks(historical_run_id, params, actor, opts)
      when is_binary(historical_run_id) and is_map(params) do
    do_rerun_checks(historical_run_id, params, actor, opts)
  end

  defp do_rerun_checks(historical_run_id, params, actor, opts) do
    Auth.authorize!(actor, :rerun_checks, {:run, historical_run_id})
    repo = Keyword.get(opts, :repo, Repo)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      case repo.get(Run, historical_run_id) do
        nil ->
          {:error, :run_not_found}

        %Run{} = hist ->
          check_names = fetch_list(params, :check_names)

          if check_names == [] do
            {:error, :no_checks_selected}
          else
            inputs =
              case fetch_val(params, :input_refs) || fetch_val(params, :data_sources) do
                list when is_list(list) -> list
                _ -> Jason.decode!(hist.data_sources_json || "[]")
              end

            target_sha =
              fetch_str(params, :candidate_commit_sha, nil) ||
                hist.candidate_commit_sha ||
                hist.head_commit_sha

            new_run_params = %{
              project_id: hist.project_id,
              mode: "goal",
              read_only_mode: true,
              goal: "Rerun checks [#{Enum.join(check_names, ", ")}] from run #{hist.id}",
              base_commit_sha: hist.base_commit_sha,
              head_commit_sha: target_sha,
              data_sources: inputs,
              creation_request_id: fetch_str(params, :request_id, nil) || fetch_str(params, :creation_request_id, nil)
            }

            with {:ok, new_run} <- create_and_start_run(new_run_params, actor, Keyword.put(opts, :start_server, false)) do
              tasks_spec =
                check_names
                |> Enum.with_index(1)
                |> Enum.map(fn {name, idx} ->
                  %{
                    "id" => "rerun_#{idx}_#{sanitize_key(name)}",
                    "kind" => "verify",
                    "check_name" => name,
                    "objective" => "Rerun registered check #{name} against #{target_sha}",
                    "deliverable" => "Verified check report for #{name}",
                    "input_refs" => inputs
                  }
                end)

              proposal = %{
                "based_on_revision" => 0,
                "proposal_type" => "initial",
                "reason" => "Historical check rerun from run #{hist.id}",
                "tasks" => tasks_spec
              }

              case RevisionEngine.apply_proposal(new_run.id, proposal,
                     repo: repo,
                     dynamic_repo: Keyword.get(opts, :dynamic_repo),
                     planner_model: "operator",
                     planner_effort: "default",
                     actor: actor.id,
                     kind: "initial"
                   ) do
                {:ok, rev_result} ->
                  if Keyword.get(opts, :start_server, true) and Process.whereis(RunSupervisor) != nil do
                    _ = RunSupervisor.ensure_started(new_run.id, repo: repo)
                  end

                  {:ok, %{run: repo.get!(Run, new_run.id), plan_revision: rev_result.plan_revision, tasks: rev_result.tasks}}

                {:error, err} ->
                  {:error, err}
              end
            end
          end
      end
    end)
  end

  # ---------------------------------------------------------------------------
  # Git Commit Pinning (Strictly Outside SQLite Transactions)
  # ---------------------------------------------------------------------------

  defp pin_commits_outside_tx(project, run_id, mode, read_only?, params, opts) do
    explicit_base = fetch_str(params, :base_commit_sha, nil)
    explicit_head = fetch_str(params, :head_commit_sha, nil)

    cond do
      is_binary(explicit_base) and SandboxPolicy.valid_commit_sha?(explicit_base) ->
        base = String.downcase(String.trim(explicit_base))

        head =
          if is_binary(explicit_head) and SandboxPolicy.valid_commit_sha?(explicit_head) do
            String.downcase(String.trim(explicit_head))
          else
            base
          end

        run_branch =
          if read_only? do
            nil
          else
            fetch_str(params, :run_branch, "refs/beam/runs/#{run_id}")
          end

        {:ok,
         %{
           base_commit_sha: base,
           head_commit_sha: head,
           run_branch: run_branch,
           mirror_path: project.local_mirror_path
         }}

      true ->
        mirror_opts = Keyword.get(opts, :mirror_opts, [])

        with {:ok, mirror_path} <- resolve_or_create_mirror(project, read_only?, mirror_opts) do
          if mode == "pr_review" do
            base_ref = fetch_str(params, :base_ref, project.default_branch || "main")
            head_ref = fetch_str(params, :pr_ref, nil) || fetch_str(params, :head_ref, base_ref)

            case Mirror.resolve_pr_commits(mirror_path, run_id, base_ref, head_ref, mirror_opts) do
              {:ok, pr_info} ->
                {:ok,
                 %{
                   base_commit_sha: pr_info.base_commit_sha,
                   head_commit_sha: pr_info.head_commit_sha,
                   run_branch: nil,
                   mirror_path: mirror_path
                 }}

              {:error, reason} ->
                {:error, reason}
            end
          else
            base_ref = fetch_str(params, :base_ref, project.default_branch || "main")

            with {:ok, base_sha} <- Mirror.pin_commit(mirror_path, base_ref, mirror_opts),
                 {:ok, run_branch} <-
                   if(read_only?,
                     do: {:ok, nil},
                     else: Mirror.init_run_branch(mirror_path, run_id, base_sha, mirror_opts)
                   ) do
              {:ok,
               %{
                 base_commit_sha: base_sha,
                 head_commit_sha: base_sha,
                 run_branch: run_branch,
                 mirror_path: mirror_path
               }}
            end
          end
        end
    end
  end

  defp resolve_or_create_mirror(project, read_only?, mirror_opts) do
    path_res =
      if is_binary(project.local_mirror_path) and project.local_mirror_path != "" do
        {:ok, project.local_mirror_path}
      else
        Mirror.mirror_path(project.id, mirror_opts)
      end

    with {:ok, path} <- path_res do
      Mirror.ensure_mirror(project.repo_url, path, Keyword.put(mirror_opts, :read_only_mode, read_only?))
    end
  end

  # ---------------------------------------------------------------------------
  # Active Run Slot & Command Receipt Helpers
  # ---------------------------------------------------------------------------

  defp check_active_slot_free(repo) do
    case repo.query!("SELECT owner_run_id FROM resource_locks WHERE lock_name = 'active_run_slot'", []) do
      %{rows: [[nil]]} ->
        :ok

      %{rows: [[owner_id]]} when is_binary(owner_id) ->
        case repo.get(Run, owner_id) do
          %Run{status: status} when status in @active_statuses ->
            {:error, :active_run_already_in_progress}

          _ ->
            # Stale lock pointing to terminal or deleted run: clear safely
            release_active_run_slot!(repo, owner_id)
            :ok
        end

      %{rows: []} ->
        repo.query!("INSERT OR IGNORE INTO resource_locks (lock_name) VALUES ('active_run_slot')", [])
        :ok
    end
  end

  defp claim_active_run_slot!(repo, run_id, owner_token, now_iso) do
    %{num_rows: changed} =
      repo.query!(
        """
        UPDATE resource_locks
        SET owner_run_id = ?1,
            owner_token = ?2,
            acquired_at = ?3,
            lease_expires_at = NULL
        WHERE lock_name = 'active_run_slot' AND owner_run_id IS NULL
        """,
        [run_id, owner_token, now_iso]
      )

    if changed == 1 do
      :ok
    else
      {:error, :active_run_already_in_progress}
    end
  end

  defp release_active_run_slot!(repo, run_id) do
    repo.query!(
      """
      UPDATE resource_locks
      SET owner_run_id = NULL,
          owner_task_id = NULL,
          owner_attempt_id = NULL,
          owner_token = NULL,
          acquired_at = NULL,
          lease_expires_at = NULL
      WHERE lock_name = 'active_run_slot' AND owner_run_id = ?1
      """,
      [run_id]
    )

    :ok
  end

  defp precheck_receipt_before_git(repo, scope_key, request_id, payload_digest) do
    case Events.check_command_receipt(scope_key, request_id, payload_digest, repo: repo) do
      :miss ->
        :ok

      {:replayed, receipt} ->
        case load_replayed_run(repo, receipt) do
          {:ok, {:replayed, run}} -> {:replayed_early, run}
          {:error, reason} -> {:error, reason}
        end

      {:error, :request_id_conflict} ->
        {:error, :request_id_conflict}
    end
  end

  defp load_replayed_run(repo, receipt) do
    with {:ok, %{"run_id" => run_id}} <- Events.decode_receipt_response(receipt),
         %Run{} = run <- repo.get(Run, run_id) do
      {:ok, {:replayed, run}}
    else
      _ -> {:error, :replayed_run_not_found}
    end
  end

  defp build_creation_digest(project_id, mode, goal, params) do
    Events.payload_digest(%{
      command: "create_and_start_run",
      project_id: project_id,
      mode: mode,
      goal: String.trim(goal),
      pr_url: fetch_val(params, :pr_url),
      pr_ref: fetch_val(params, :pr_ref),
      base_ref: fetch_val(params, :base_ref),
      read_only_mode: mode == "pr_review" or fetch_bool(params, :read_only_mode)
    })
  end

  defp check_optional_receipt(_repo, _scope, nil, _payload), do: :ok
  defp check_optional_receipt(_repo, _scope, "", _payload), do: :ok

  defp check_optional_receipt(repo, scope_key, request_id, payload) do
    digest = Events.payload_digest(payload)

    case Events.check_command_receipt(scope_key, request_id, digest, repo: repo) do
      :miss -> :ok
      {:replayed, receipt} -> {:ok, {:replayed, receipt}}
      {:error, :request_id_conflict} -> {:error, :request_id_conflict}
    end
  end

  defp record_optional_receipt!(_repo, _scope, nil, _cmd, _payload, _resp, _run_id, _actor), do: :ok
  defp record_optional_receipt!(_repo, _scope, "", _cmd, _payload, _resp, _run_id, _actor), do: :ok

  defp record_optional_receipt!(repo, scope_key, request_id, cmd, payload, resp, run_id, actor_id) do
    digest = Events.payload_digest(payload)

    {:ok, _} =
      Events.record_command_receipt(scope_key, request_id, cmd, resp,
        repo: repo,
        run_id: run_id,
        actor: actor_id,
        payload_digest: digest
      )

    :ok
  end

  # ---------------------------------------------------------------------------
  # Generic Helpers
  # ---------------------------------------------------------------------------

  defp fetch_project(repo, id) when is_binary(id) do
    case repo.get(Project, id) do
      %Project{} = project -> {:ok, project}
      nil -> {:error, :project_not_found}
    end
  end

  defp fetch_project(_repo, _), do: {:error, :project_not_found}

  defp validate_mode_and_goal(mode, goal) do
    cond do
      mode not in Run.modes() -> {:error, {:invalid_mode, mode}}
      not is_binary(goal) or String.trim(goal) == "" -> {:error, :missing_goal}
      true -> :ok
    end
  end

  defp find_any_active_run(repo) do
    Run
    |> where([r], r.status in ^@active_statuses)
    |> order_by([r], desc: r.inserted_at)
    |> limit(1)
    |> repo.one()
  end

  defp maybe_filter_eq(query, _field, nil), do: query
  defp maybe_filter_eq(query, field, val), do: where(query, [r], field(r, ^field) == ^val)

  defp maybe_limit(query, nil), do: query
  defp maybe_limit(query, n) when is_integer(n) and n > 0, do: limit(query, ^n)

  defp sanitize_key(name) do
    name
    |> to_string()
    |> String.downcase()
    |> String.replace(~r/[^a-z0-9_-]+/, "_")
    |> String.slice(0, 48)
  end

  defp run_in_immediate_tx(repo, fun) do
    if repo.in_transaction?() do
      fun.()
    else
      case repo.transaction(
             fn ->
               case fun.() do
                 {:ok, val} -> {:ok, val}
                 {:error, reason} -> repo.rollback(reason)
               end
             end,
             mode: :immediate
           ) do
        {:ok, {:ok, val}} -> {:ok, val}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  defp maybe_broadcast(repo, true, events) when is_list(events) and events != [] do
    if not repo.in_transaction?() do
      Events.broadcast_after_commit(events)
    end

    :ok
  end

  defp maybe_broadcast(_repo, _broadcast?, _events), do: :ok

  defp with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  defp with_optional_dynamic_repo(repo, dynamic_pid, fun) do
    previous = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(previous)
    end
  end

  defp fetch_val(map, key) when is_atom(key) do
    case Map.fetch(map, key) do
      {:ok, val} -> val
      :error -> Map.get(map, Atom.to_string(key))
    end
  end

  defp fetch_str(map, key, default) do
    case fetch_val(map, key) do
      s when is_binary(s) -> s
      a when is_atom(a) and not is_nil(a) -> Atom.to_string(a)
      _ -> default
    end
  end

  defp fetch_list(map, key) do
    case fetch_val(map, key) do
      list when is_list(list) -> list
      _ -> []
    end
  end

  defp fetch_bool(map, key), do: fetch_val(map, key) in [true, 1, "true"]

  defp fetch_pos_int(map, key, default) do
    case fetch_val(map, key) do
      n when is_integer(n) and n > 0 -> n
      _ -> default
    end
  end

  defp fetch_non_neg_int(map, key, default) do
    case fetch_val(map, key) do
      n when is_integer(n) and n >= 0 -> n
      _ -> default
    end
  end

  defp fetch_int_in_range(map, key, default, lo, hi) do
    case fetch_val(map, key) do
      n when is_integer(n) and n >= lo and n <= hi -> n
      _ -> default
    end
  end

  defp maybe_put_kw(kw, _k, nil), do: kw
  defp maybe_put_kw(kw, k, v), do: Keyword.put(kw, k, v)
end
