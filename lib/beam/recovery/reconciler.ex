defmodule Beam.Recovery.Reconciler do
  @moduledoc """
  Crash recovery and restart reconciliation engine
  (`IMPLEMENTATION_PLAN.md` §2.2, §5.2, §5.3, M4/M6/M8).

  Reconciles all in-flight and uncertain state cleanly before new conflicting
  work is admitted, keeping ALL Git, connector, and provider I/O strictly
  OUTSIDE SQLite transactions:

  - Refreshes `'active_run_slot'` `owner_token` when an active non-terminal run
    exists (clearing it ONLY when no active non-terminal run exists) and
    releases stale `'sandbox_slot'` / `'git_integration_slot'` leases from dead
    workers.
  - Finds orphaned `'in_progress'` `task_attempts` whose worker PID is dead or
    absent in `Beam.RunRegistry` and reconciles them via
    `reconcile_crashed_attempt/2` (capturing redacted dirty diffs into
    `artifact_records`, removing stale `.git/index.lock` & dirty worktrees,
    releasing `task_write_reservations`, and resetting retryable tasks cleanly).
  - Reconciles `'uncertain_reconciling'` `budget_reservations` via
    `Beam.Budget.reconcile_uncertain_turn/2` (never refunding dispatched
    Opus turns).
  - Reconciles `'in_flight'` / `'uncertain_needs_reconcile'` `'connector_fetch'`
    `external_actions` via durable receipts (`Beam.Connectors.Source.reconcile_receipt/2`)
    with ZERO duplicate fetches.
  - Reconciles `'in_flight'` / `'uncertain_needs_reconcile'` `'git_create_pr'` /
    `'git_push_branch'` `external_actions` via
    `Beam.Git.Publisher.find_existing_pr/3` restoring the exact accepted PR
    with ZERO duplicate PRs.
  """

  import Ecto.Query

  alias Beam.{Approvals, Budget, Events, Publishing, Redactor, Repo}
  alias Beam.Connectors.Source
  alias Beam.Connectors.Source.FetchResult
  alias Beam.Git.{Mirror, Worktree}

  alias Beam.Schemas.{
    ArtifactRecord,
    BudgetReservation,
    ExternalAction,
    Project,
    Run,
    Task,
    TaskAttempt,
    Validations
  }

  @active_run_statuses Run.active_statuses()
  @diff_retention_days 30
  @max_diff_bytes 262_144

  # ---------------------------------------------------------------------------
  # Full & Per-Run Reconciliation
  # ---------------------------------------------------------------------------

  @doc """
  Reconciles global locks, orphaned attempts, uncertain Opus turns, uncertain
  connector fetches, and uncertain Git PR publishes across all runs.
  """
  @spec reconcile_all(keyword()) :: {:ok, map()} | {:error, term()}
  def reconcile_all(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    boot_id = Keyword.get(opts, :boot_id) || "#{node()}:#{Validations.uuid7()}"

    # Phase A: Atomic lock maintenance + mark orphaned attempts & uncertain rows
    phase_a_res =
      run_in_immediate_tx(repo, fn ->
        {active_run_ids, released_locks} = reconcile_global_locks_in_tx!(repo, boot_id, now_utc, opts)
        attempt_ids = collect_and_mark_orphaned_attempts_in_tx!(repo, nil, now_utc, opts)
        turn_ids = collect_and_mark_uncertain_turns_in_tx!(repo, nil, now_utc)
        {fetch_actions, publish_actions} = collect_and_mark_uncertain_actions_in_tx!(repo, nil, now_utc)

        {:ok,
         %{
           active_run_ids: active_run_ids,
           released_locks: released_locks,
           attempt_ids: attempt_ids,
           turn_ids: turn_ids,
           fetch_actions: fetch_actions,
           publish_actions: publish_actions
         }}
      end)

    with {:ok, plan} <- phase_a_res do
      run_reconciliation_phases(plan, boot_id, opts)
    end
  end

  @doc """
  Reconciles orphaned attempts, uncertain Opus turns, uncertain connector
  fetches, and uncertain publish actions scoped to a single `run_id`.
  """
  @spec reconcile_run(String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  def reconcile_run(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    boot_id = Keyword.get(opts, :boot_id) || "#{node()}:#{Validations.uuid7()}"

    phase_a_res =
      run_in_immediate_tx(repo, fn ->
        case repo.get(Run, run_id) do
          nil ->
            {:error, :run_not_found}

          %Run{} = run ->
            released_locks = release_stale_worker_locks_for_run_in_tx!(repo, run.id, opts)
            attempt_ids = collect_and_mark_orphaned_attempts_in_tx!(repo, run.id, now_utc, opts)
            turn_ids = collect_and_mark_uncertain_turns_in_tx!(repo, run.id, now_utc)
            {fetch_actions, publish_actions} = collect_and_mark_uncertain_actions_in_tx!(repo, run.id, now_utc)

            active_ids = if run.status in @active_run_statuses, do: [run.id], else: []

            {:ok,
             %{
               active_run_ids: active_ids,
               released_locks: released_locks,
               attempt_ids: attempt_ids,
               turn_ids: turn_ids,
               fetch_actions: fetch_actions,
               publish_actions: publish_actions
             }}
        end
      end)

    with {:ok, plan} <- phase_a_res do
      run_reconciliation_phases(plan, boot_id, opts)
    end
  end

  # ---------------------------------------------------------------------------
  # Crashed Attempt & Dirty Worktree Reconciliation
  # ---------------------------------------------------------------------------

  @doc """
  Reconciles a single crashed or orphaned `task_attempt`.

  - For `edit` attempts with a worktree:
    1. Marks `reconciliation_status = 'pending'` (blocking concurrent retry claims).
    2. Calls `Beam.Git.Worktree.reconcile_crashed_worktree/3` OUTSIDE SQLite
       (checking interrupted-promotion CAS first; otherwise capturing a bounded
       redacted dirty diff, clearing stale `.git/index.lock`, removing & pruning
       the dirty worktree).
    3. Stores the redacted dirty diff in `artifact_records`, marks the attempt
       `outcome_status = 'failed'`, `reconciliation_status = 'reconciled_discarded'`,
       clears `task_write_reservations.is_active = 0`, releases any held locks,
       and resets retryable tasks (`active_attempt_id = NULL`, `status = 'ready'`)
       so the scheduler can retry cleanly in a fresh worktree.
  - For non-edit crashed attempts (or edit attempts without a worktree):
    marks `reconciliation_status = 'reconciled_clean'`, releases locks, and
    unblocks clean retry.
  """
  @spec reconcile_crashed_attempt(String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  def reconcile_crashed_attempt(attempt_id, opts \\ []) when is_binary(attempt_id) do
    repo = Keyword.get(opts, :repo, Repo)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      do_reconcile_crashed_attempt(repo, attempt_id, opts)
    end)
  end

  defp do_reconcile_crashed_attempt(repo, attempt_id, opts) do
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    cli_opts = Keyword.take(opts, [:git_bin, :timeout_ms, :env])

    with {:ok, attempt, task, run, project} <- load_attempt_context(repo, attempt_id) do
      cond do
        attempt.reconciliation_status in ["reconciled_clean", "reconciled_discarded"] ->
          {:ok, %{outcome: :already_reconciled, attempt: attempt, task: task}}

        task.kind == "edit" and is_binary(attempt.worktree_path) and attempt.worktree_path != "" ->
          reconcile_crashed_edit_attempt(repo, attempt, task, run, project, now_utc, cli_opts, opts, broadcast?)

        true ->
          reconcile_crashed_non_edit_attempt(repo, attempt, task, run, now_utc, broadcast?)
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Phase Execution Helpers
  # ---------------------------------------------------------------------------

  defp run_reconciliation_phases(plan, boot_id, opts) do
    # Phase B: Reconcile orphaned / crashed attempts
    reconciled_attempts =
      Enum.map(plan.attempt_ids, fn attempt_id ->
        {attempt_id, reconcile_crashed_attempt(attempt_id, opts)}
      end)

    # Phase C: Reconcile uncertain Opus turns
    reconcile_turn_fn = Keyword.get(opts, :reconcile_turn_fn, &Budget.reconcile_uncertain_turn/2)

    reconciled_turns =
      Enum.map(plan.turn_ids, fn reservation_id ->
        turn_opts = Keyword.take(opts, [:repo, :now_utc, :broadcast])
        {reservation_id, reconcile_turn_fn.(reservation_id, turn_opts)}
      end)

    # Phase D: Reconcile uncertain connector_fetch actions via durable receipt (0 duplicate fetches!)
    reconciled_fetches =
      Enum.map(plan.fetch_actions, fn action ->
        {action.id, reconcile_connector_fetch_action(action, opts)}
      end)

    # Phase E: Reconcile uncertain git_create_pr / git_push_branch actions via find_existing_pr (0 duplicate PRs!)
    reconciled_publishes =
      Enum.map(plan.publish_actions, fn action ->
        {action.id, Publishing.reconcile_external_publish_action(action, opts)}
      end)

    {:ok,
     %{
       boot_id: boot_id,
       active_run_ids: plan.active_run_ids,
       released_locks: plan.released_locks,
       reconciled_attempts: reconciled_attempts,
       reconciled_turns: reconciled_turns,
       reconciled_fetches: reconciled_fetches,
       reconciled_publishes: reconciled_publishes
     }}
  end

  # ---------------------------------------------------------------------------
  # Phase A Helpers (Inside BEGIN IMMEDIATE)
  # ---------------------------------------------------------------------------

  defp reconcile_global_locks_in_tx!(repo, boot_id, now_utc, opts) do
    now_iso = Validations.iso8601_usec(now_utc)

    active_runs =
      Run
      |> where([r], r.status in ^@active_run_statuses)
      |> order_by([r], desc: r.inserted_at)
      |> repo.all()

    active_run_ids = Enum.map(active_runs, & &1.id)
    active_id_set = MapSet.new(active_run_ids)

    # (a.1) active_run_slot: preserve & refresh if an active non-terminal run exists; clear ONLY if none exists
    released_active =
      case repo.query!(
             "SELECT owner_run_id FROM resource_locks WHERE lock_name = 'active_run_slot'",
             []
           ) do
        %{rows: [[current_owner_run_id]]} ->
          chosen_active_id =
            cond do
              is_binary(current_owner_run_id) and MapSet.member?(active_id_set, current_owner_run_id) ->
                current_owner_run_id

              active_run_ids != [] ->
                hd(active_run_ids)

              true ->
                nil
            end

          if is_binary(chosen_active_id) do
            repo.query!(
              """
              UPDATE resource_locks
              SET owner_run_id = ?1,
                  owner_token = ?2,
                  acquired_at = COALESCE(acquired_at, ?3),
                  lease_expires_at = NULL
              WHERE lock_name = 'active_run_slot'
              """,
              [chosen_active_id, boot_id, now_iso]
            )

            []
          else
            if is_binary(current_owner_run_id) do
              repo.query!(
                """
                UPDATE resource_locks
                SET owner_run_id = NULL,
                    owner_task_id = NULL,
                    owner_attempt_id = NULL,
                    owner_token = NULL,
                    acquired_at = NULL,
                    lease_expires_at = NULL
                WHERE lock_name = 'active_run_slot'
                """,
                []
              )

              ["active_run_slot"]
            else
              []
            end
          end

        _ ->
          []
      end

    # (a.2) sandbox_slot & git_integration_slot: release if owning worker is dead/absent
    %{rows: worker_lock_rows} =
      repo.query!(
        """
        SELECT lock_name, owner_attempt_id
        FROM resource_locks
        WHERE lock_name IN ('sandbox_slot', 'git_integration_slot')
          AND (owner_attempt_id IS NOT NULL OR owner_run_id IS NOT NULL)
        """,
        []
      )

    released_slots =
      Enum.reduce(worker_lock_rows, [], fn [lock_name, owner_attempt_id], acc ->
        if not worker_alive?(owner_attempt_id, opts) do
          repo.query!(
            """
            UPDATE resource_locks
            SET owner_run_id = NULL,
                owner_task_id = NULL,
                owner_attempt_id = NULL,
                owner_token = NULL,
                acquired_at = NULL,
                lease_expires_at = NULL
            WHERE lock_name = ?1
            """,
            [lock_name]
          )

          [lock_name | acc]
        else
          acc
        end
      end)

    {active_run_ids, released_active ++ Enum.reverse(released_slots)}
  end

  defp release_stale_worker_locks_for_run_in_tx!(repo, run_id, opts) do
    %{rows: rows} =
      repo.query!(
        """
        SELECT lock_name, owner_attempt_id
        FROM resource_locks
        WHERE lock_name IN ('sandbox_slot', 'git_integration_slot')
          AND owner_run_id = ?1
        """,
        [run_id]
      )

    Enum.reduce(rows, [], fn [lock_name, owner_attempt_id], acc ->
      if not worker_alive?(owner_attempt_id, opts) do
        repo.query!(
          """
          UPDATE resource_locks
          SET owner_run_id = NULL,
              owner_task_id = NULL,
              owner_attempt_id = NULL,
              owner_token = NULL,
              acquired_at = NULL,
              lease_expires_at = NULL
          WHERE lock_name = ?1
          """,
          [lock_name]
        )

        [lock_name | acc]
      else
        acc
      end
    end)
    |> Enum.reverse()
  end

  defp collect_and_mark_orphaned_attempts_in_tx!(repo, run_id_or_nil, now_utc, opts) do
    candidates =
      TaskAttempt
      |> maybe_filter_run(run_id_or_nil)
      |> where(
        [a],
        a.outcome_status in ["in_progress", "needs_reconciliation"] or
          a.reconciliation_status == "pending"
      )
      |> order_by([a], asc: a.started_at)
      |> repo.all()

    orphans = Enum.reject(candidates, fn a -> worker_alive?(a.id, opts) end)
    now_iso = Validations.iso8601_usec(now_utc)

    Enum.map(orphans, fn attempt ->
      if attempt.outcome_status == "in_progress" do
        next_recon = if is_binary(attempt.worktree_path) and attempt.worktree_path != "", do: "pending", else: "none"

        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'reconciled_orphan',
              outcome_status = 'needs_reconciliation',
              reconciliation_status = ?1,
              heartbeat_at = ?2
          WHERE id = ?3 AND outcome_status = 'in_progress'
          """,
          [next_recon, now_iso, attempt.id]
        )
      end

      attempt.id
    end)
  end

  defp collect_and_mark_uncertain_turns_in_tx!(repo, run_id_or_nil, now_utc) do
    now_iso = Validations.iso8601_usec(now_utc)

    rows =
      BudgetReservation
      |> maybe_filter_run(run_id_or_nil)
      |> where([b], b.status in ["dispatched", "uncertain_reconciling"])
      |> order_by([b], asc: b.inserted_at)
      |> repo.all()

    Enum.map(rows, fn res ->
      if res.status == "dispatched" do
        repo.query!(
          """
          UPDATE budget_reservations
          SET status = 'uncertain_reconciling',
              updated_at = ?1
          WHERE id = ?2 AND status = 'dispatched'
          """,
          [now_iso, res.id]
        )
      end

      res.id
    end)
  end

  defp collect_and_mark_uncertain_actions_in_tx!(repo, run_id_or_nil, now_utc) do
    now_iso = Validations.iso8601_usec(now_utc)

    actions =
      ExternalAction
      |> maybe_filter_run(run_id_or_nil)
      |> where([ea], ea.status in ["in_flight", "uncertain_needs_reconcile"])
      |> order_by([ea], asc: ea.inserted_at)
      |> repo.all()

    marked =
      Enum.map(actions, fn ea ->
        if ea.status == "in_flight" do
          repo.query!(
            """
            UPDATE external_actions
            SET status = 'uncertain_needs_reconcile',
                updated_at = ?1
            WHERE id = ?2 AND status = 'in_flight'
            """,
            [now_iso, ea.id]
          )

          %{ea | status: "uncertain_needs_reconcile"}
        else
          ea
        end
      end)

    fetches = Enum.filter(marked, &(&1.action_kind == "connector_fetch"))
    publishes = Enum.filter(marked, &(&1.action_kind in ["git_create_pr", "git_push_branch"]))
    {fetches, publishes}
  end

  # ---------------------------------------------------------------------------
  # Phase B: Crashed Attempt Internals
  # ---------------------------------------------------------------------------

  defp reconcile_crashed_edit_attempt(repo, attempt, task, run, project, now_utc, cli_opts, opts, broadcast?) do
    now_iso = Validations.iso8601_usec(now_utc)

    # First ensure reconciliation_status = 'pending' to block concurrent Scheduler retries
    _ =
      run_in_immediate_tx(repo, fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET reconciliation_status = 'pending',
              outcome_status = CASE WHEN outcome_status = 'in_progress' THEN 'needs_reconciliation' ELSE outcome_status END,
              process_status = CASE WHEN process_status IN ('starting', 'running') THEN 'crashed' ELSE process_status END
          WHERE id = ?1
          """,
          [attempt.id]
        )

        {:ok, :marked_pending}
      end)

    mirror_path = Keyword.get(opts, :mirror_path) || project.local_mirror_path
    run_ref = run.run_branch || "refs/beam/runs/#{run.id}"

    # Pure Git reconciliation strictly OUTSIDE SQLite transaction
    wt_result =
      if is_binary(mirror_path) and File.exists?(Path.join(mirror_path, "HEAD")) do
        Worktree.reconcile_crashed_worktree(
          mirror_path,
          attempt.worktree_path,
          cli_opts ++ [run_ref: run_ref, result_commit_sha: attempt.result_commit_sha]
        )
      else
        dirty_info =
          case Worktree.capture_dirty_diff(attempt.worktree_path, cli_opts) do
            {:ok, info} ->
              info

            _ ->
              %{
                content: "",
                was_truncated: false,
                byte_size: 0,
                original_bytes: 0,
                dirty_files: [],
                has_index_lock: false
              }
          end

        _ = File.rm_rf(attempt.worktree_path)
        {:ok, :discarded, %{dirty_diff: dirty_info, had_index_lock: dirty_info.has_index_lock, removed: true}}
      end

    case wt_result do
      {:ok, :already_promoted, info} ->
        on_candidate_changed = Keyword.get(opts, :on_candidate_commit_changed_fn, &Budget.on_candidate_commit_changed/3)

        tx_res =
          run_in_immediate_tx(repo, fn ->
            repo.query!(
              """
              UPDATE task_attempts
              SET process_status = 'exited_ok',
                  outcome_status = 'completed_valid',
                  reconciliation_status = 'reconciled_clean',
                  result_commit_sha = ?1,
                  finished_at = COALESCE(finished_at, ?2)
              WHERE id = ?3
              """,
              [info.commit_sha, now_iso, attempt.id]
            )

            repo.query!(
              """
              UPDATE tasks
              SET status = 'completed',
                  finding_status = 'accepted_confirmed',
                  active_attempt_id = NULL,
                  updated_at = ?1
              WHERE id = ?2
              """,
              [now_iso, task.id]
            )

            clear_write_reservations_and_locks_in_tx!(repo, task.id, attempt.id, now_iso)

            if run.candidate_commit_sha != info.commit_sha do
              _ =
                on_candidate_changed.(
                  run.id,
                  info.commit_sha,
                  repo: repo,
                  preserve_evidence_ids: [],
                  actor: "reconciler"
                )
            end

            event =
              Events.append_event!(
                run.id,
                %{
                  event_type: "worktree_reconciled_already_promoted",
                  entity_type: "task_attempt",
                  entity_id: attempt.id,
                  actor: "reconciler",
                  occurred_at: now_utc,
                  payload: %{
                    task_id: task.id,
                    attempt_id: attempt.id,
                    commit_sha: info.commit_sha,
                    ref: info.ref
                  }
                },
                repo: repo
              )

            {:ok,
             %{
               outcome: :reconciled_clean,
               already_promoted: true,
               commit_sha: info.commit_sha,
               attempt: repo.get!(TaskAttempt, attempt.id),
               task: repo.get!(Task, task.id),
               event: event
             }}
          end)

        case tx_res do
          {:ok, %{event: event} = res} ->
            if broadcast?, do: Events.broadcast_after_commit(event)
            {:ok, res}

          {:error, reason} ->
            {:error, reason}
        end

      {:ok, :discarded, %{dirty_diff: dirty_info, had_index_lock: had_lock}} ->
        diff_file = write_dirty_diff_artifact!(run.id, attempt.id, dirty_info, opts)

        tx_res =
          run_in_immediate_tx(repo, fn ->
            artifact =
              ArtifactRecord.changeset(%ArtifactRecord{}, %{
                id: Validations.uuid7(),
                run_id: run.id,
                task_id: task.id,
                attempt_id: attempt.id,
                artifact_kind: "diff_patch",
                storage_path: diff_file.storage_path,
                content_type: "text/x-diff",
                sha256_digest: diff_file.sha256_digest,
                byte_size: diff_file.byte_size,
                max_bytes_limit: max(@max_diff_bytes, diff_file.byte_size),
                was_truncated: diff_file.was_truncated,
                redaction_status: "redacted",
                redaction_rules_version: 1,
                retention_expires_at: DateTime.add(now_utc, @diff_retention_days * 86_400, :second),
                created_at: now_utc
              })
              |> repo.insert!()

            repo.query!(
              """
              UPDATE task_attempts
              SET process_status = CASE WHEN process_status IN ('starting', 'running') THEN 'crashed' ELSE process_status END,
                  outcome_status = 'failed',
                  reconciliation_status = 'reconciled_discarded',
                  error_code = COALESCE(error_code, 'worker_crashed_mid_edit'),
                  error_summary = ?1,
                  finished_at = COALESCE(finished_at, ?2)
              WHERE id = ?3
              """,
              ["Dirty worktree reconciled and discarded after crash (artifact #{artifact.id})", now_iso, attempt.id]
            )

            clear_write_reservations_and_locks_in_tx!(repo, task.id, attempt.id, now_iso)

            live_task = repo.get!(Task, task.id)
            retryable? = live_task.attempt_count < live_task.max_attempts
            next_task_status = if retryable?, do: "ready", else: "failed"

            repo.query!(
              """
              UPDATE tasks
              SET status = ?1,
                  active_attempt_id = NULL,
                  updated_at = ?2
              WHERE id = ?3
              """,
              [next_task_status, now_iso, task.id]
            )

            event =
              Events.append_event!(
                run.id,
                %{
                  event_type: "worktree_reconciled_after_crash",
                  entity_type: "task_attempt",
                  entity_id: attempt.id,
                  actor: "reconciler",
                  occurred_at: now_utc,
                  payload: %{
                    task_id: task.id,
                    attempt_id: attempt.id,
                    artifact_id: artifact.id,
                    dirty_files: dirty_info.dirty_files,
                    had_index_lock: had_lock,
                    retryable: retryable?
                  }
                },
                repo: repo
              )

            {:ok,
             %{
               outcome: :reconciled_discarded,
               artifact: artifact,
               dirty_files: dirty_info.dirty_files,
               had_index_lock: had_lock,
               retryable?: retryable?,
               attempt: repo.get!(TaskAttempt, attempt.id),
               task: repo.get!(Task, task.id),
               event: event
             }}
          end)

        case tx_res do
          {:ok, %{event: event} = res} ->
            if broadcast?, do: Events.broadcast_after_commit(event)
            {:ok, res}

          {:error, reason} ->
            {:error, reason}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp reconcile_crashed_non_edit_attempt(repo, attempt, task, run, now_utc, broadcast?) do
    now_iso = Validations.iso8601_usec(now_utc)

    if is_binary(attempt.isolated_workdir) and attempt.isolated_workdir != "" do
      _ = Mirror.cleanup_readonly_snapshot(attempt.isolated_workdir)
    end

    tx_res =
      run_in_immediate_tx(repo, fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = CASE WHEN process_status IN ('starting', 'running') THEN 'crashed' ELSE process_status END,
              outcome_status = 'failed',
              reconciliation_status = 'reconciled_clean',
              error_code = COALESCE(error_code, 'worker_crashed'),
              finished_at = COALESCE(finished_at, ?1)
          WHERE id = ?2
          """,
          [now_iso, attempt.id]
        )

        clear_write_reservations_and_locks_in_tx!(repo, task.id, attempt.id, now_iso)

        live_task = repo.get!(Task, task.id)
        retryable? = live_task.attempt_count < live_task.max_attempts

        if live_task.status in ["claimed", "running", "awaiting_integration"] do
          next_status = if retryable?, do: "ready", else: "failed"

          repo.query!(
            """
            UPDATE tasks
            SET status = ?1,
                active_attempt_id = NULL,
                updated_at = ?2
            WHERE id = ?3
            """,
            [next_status, now_iso, task.id]
          )
        else
          repo.query!(
            """
            UPDATE tasks
            SET active_attempt_id = CASE WHEN active_attempt_id = ?1 THEN NULL ELSE active_attempt_id END,
                updated_at = ?2
            WHERE id = ?3
            """,
            [attempt.id, now_iso, task.id]
          )
        end

        event =
          Events.append_event!(
            run.id,
            %{
              event_type: "attempt_reconciled_after_crash",
              entity_type: "task_attempt",
              entity_id: attempt.id,
              actor: "reconciler",
              occurred_at: now_utc,
              payload: %{
                task_id: task.id,
                attempt_id: attempt.id,
                retryable: retryable?
              }
            },
            repo: repo
          )

        {:ok,
         %{
           outcome: :reconciled_clean,
           retryable?: retryable?,
           attempt: repo.get!(TaskAttempt, attempt.id),
           task: repo.get!(Task, task.id),
           event: event
         }}
      end)

    case tx_res do
      {:ok, %{event: event} = res} ->
        if broadcast?, do: Events.broadcast_after_commit(event)
        {:ok, res}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Phase D: Durable-Receipt Connector Fetch Reconciliation (0 Duplicate Fetches)
  # ---------------------------------------------------------------------------

  defp reconcile_connector_fetch_action(%ExternalAction{} = action, opts) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    connector_opts =
      opts
      |> Keyword.get(:connector_opts, [])
      |> maybe_put_kw(:fixtures_dir, Keyword.get(opts, :fixtures_dir))
      |> maybe_put_kw(:connector_adapter, Keyword.get(opts, :connector_adapter))

    # Inspect durable disk receipt + SHA-256 fixture strictly OUTSIDE SQLite tx — NEVER calls fetch_pinned!
    case Source.reconcile_receipt(action.id, connector_opts) do
      {:ok, %FetchResult{} = fetch_result} ->
        Approvals.finalize_reconciled_fetch(
          action.id,
          fetch_result,
          repo: repo,
          now_utc: now_utc,
          broadcast: broadcast?,
          reconciled: true
        )

      {:error, reason} ->
        # NEVER silently re-fetch a consumed single-use approval!
        now_iso = Validations.iso8601_usec(now_utc)
        summary = Redactor.redact("fetch_reconciliation_required: #{inspect(reason)}")

        tx_res =
          run_in_immediate_tx(repo, fn ->
            repo.query!(
              """
              UPDATE external_actions
              SET status = 'failed',
                  error_summary = ?1,
                  reconciled_at = ?2,
                  completed_at = COALESCE(completed_at, ?2),
                  updated_at = ?2
              WHERE id = ?3
              """,
              [summary, now_iso, action.id]
            )

            if action.task_id do
              repo.query!(
                """
                UPDATE tasks
                SET status = 'blocked',
                    finding_status = 'unverified',
                    updated_at = ?1
                WHERE id = ?2
                """,
                [now_iso, action.task_id]
              )
            end

            event =
              Events.append_event!(
                action.run_id,
                %{
                  event_type: "connector_fetch_reconciliation_failed",
                  entity_type: "external_action",
                  entity_id: action.id,
                  actor: "reconciler",
                  occurred_at: now_utc,
                  payload: %{
                    external_action_id: action.id,
                    task_id: action.task_id,
                    reason: summary,
                    remediation: "Authorize a fresh Fetch once request or attach an approved sanitized local snapshot."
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

        {:error, {:fetch_reconciliation_required, reason}}
    end
  end

  # ---------------------------------------------------------------------------
  # Utility Helpers
  # ---------------------------------------------------------------------------

  defp clear_write_reservations_and_locks_in_tx!(repo, task_id, attempt_id, now_iso) do
    repo.query!(
      """
      UPDATE task_write_reservations
      SET is_active = 0,
          updated_at = ?1
      WHERE task_id = ?2
      """,
      [now_iso, task_id]
    )

    repo.query!(
      """
      UPDATE resource_locks
      SET owner_run_id = NULL,
          owner_task_id = NULL,
          owner_attempt_id = NULL,
          owner_token = NULL,
          acquired_at = NULL,
          lease_expires_at = NULL
      WHERE lock_name IN ('sandbox_slot', 'git_integration_slot')
        AND owner_attempt_id = ?1
      """,
      [attempt_id]
    )

    :ok
  end

  defp write_dirty_diff_artifact!(run_id, attempt_id, dirty_info, opts) do
    raw = Map.get(dirty_info, :content, "") || ""
    capped = Redactor.redact_and_truncate(raw, @max_diff_bytes)

    artifacts_root =
      Keyword.get(opts, :artifacts_dir) ||
        Path.join(
          Application.get_env(:beam, :data_dir) || Path.join(System.tmp_dir!(), "beam_data"),
          "artifacts"
        )

    dir = Path.join(artifacts_root, run_id)
    File.mkdir_p!(dir)
    path = Path.join(dir, "crashed_attempt_#{attempt_id}_#{Validations.uuid7()}.patch")
    File.write!(path, capped.content)

    %{
      storage_path: path,
      sha256_digest: Validations.sha256_hex(capped.content),
      byte_size: capped.byte_size,
      was_truncated: capped.was_truncated or Map.get(dirty_info, :was_truncated, false)
    }
  end

  defp worker_alive?(nil, _opts), do: false

  defp worker_alive?(attempt_id, opts) when is_binary(attempt_id) do
    if Keyword.get(opts, :ignore_registry, false) do
      false
    else
      registry = Keyword.get(opts, :registry, Beam.RunRegistry)

      if Process.whereis(registry) do
        case Registry.lookup(registry, {:worker, attempt_id}) do
          [{pid, _val} | _] when is_pid(pid) -> Process.alive?(pid)
          _ -> false
        end
      else
        false
      end
    end
  end

  defp load_attempt_context(repo, attempt_id) do
    with %TaskAttempt{} = attempt <- repo.get(TaskAttempt, attempt_id),
         %Task{} = task <- repo.get(Task, attempt.task_id),
         %Run{} = run <- repo.get(Run, attempt.run_id),
         %Project{} = project <- repo.get(Project, run.project_id) do
      {:ok, attempt, task, run, project}
    else
      nil -> {:error, :attempt_not_found}
    end
  end

  defp maybe_filter_run(query, nil), do: query
  defp maybe_filter_run(query, run_id) when is_binary(run_id), do: where(query, [x], x.run_id == ^run_id)

  defp maybe_put_kw(kw, _key, nil), do: kw
  defp maybe_put_kw(kw, key, val), do: Keyword.put(kw, key, val)

  defp run_in_immediate_tx(repo, fun) do
    if repo.in_transaction?() do
      fun.()
    else
      case repo.transaction(
             fn ->
               case fun.() do
                 {:ok, val} -> val
                 {:error, reason} -> repo.rollback(reason)
               end
             end,
             mode: :immediate
           ) do
        {:ok, val} -> {:ok, val}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  defp with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  defp with_optional_dynamic_repo(repo, dynamic_pid, fun) do
    prev = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(prev)
    end
  end
end
