defmodule Beam.Recovery.Reconciler.Boot do
  @moduledoc false
  alias Beam.Recovery.Reconciler.EditAttempts
  alias Beam.Recovery.Reconciler.ExternalActions
  alias Beam.Recovery.Reconciler.Persistence
  alias Beam.Recovery.Reconciler.UncertainActions
  alias Beam.Recovery.Reconciler.Worktrees
  import Ecto.Query
  alias Beam.Budget
  alias Beam.Publishing
  alias Beam.Repo
  alias Beam.Schemas.BudgetReservation
  alias Beam.Schemas.Run
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations
  @active_run_statuses Run.active_statuses()

  def reconcile_all(opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    boot_id = Keyword.get(opts, :boot_id) || "#{node()}:#{Validations.uuid7()}"

    # Phase A: Atomic lock maintenance + mark orphaned attempts & uncertain rows
    phase_a_res =
      Persistence.run_in_immediate_tx(repo, fn ->
        {active_run_ids, released_locks} =
          reconcile_global_locks_in_tx!(repo, boot_id, now_utc, opts)

        attempt_ids = collect_and_mark_orphaned_attempts_in_tx!(repo, nil, now_utc, opts)
        turn_ids = collect_and_mark_uncertain_turns_in_tx!(repo, nil, now_utc)
        reserved_turn_ids = collect_orphaned_reserved_turns_in_tx!(repo, nil, opts)

        {fetch_actions, publish_actions} =
          UncertainActions.collect_and_mark_uncertain_actions_in_tx!(
            repo,
            nil,
            now_utc
          )

        {:ok,
         %{
           run_id: nil,
           active_run_ids: active_run_ids,
           released_locks: released_locks,
           attempt_ids: attempt_ids,
           turn_ids: turn_ids,
           reserved_turn_ids: reserved_turn_ids,
           fetch_actions: fetch_actions,
           publish_actions: publish_actions
         }}
      end)

    with {:ok, plan} <- phase_a_res do
      run_reconciliation_phases(plan, boot_id, opts)
    end
  end

  def reconcile_run(run_id, opts \\ []) when is_binary(run_id) do
    repo = Keyword.get(opts, :repo, Repo)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    boot_id = Keyword.get(opts, :boot_id) || "#{node()}:#{Validations.uuid7()}"

    phase_a_res =
      Persistence.run_in_immediate_tx(repo, fn ->
        case repo.get(Run, run_id) do
          nil ->
            {:error, :run_not_found}

          %Run{} = run ->
            released_locks = release_stale_worker_locks_for_run_in_tx!(repo, run.id, opts)
            attempt_ids = collect_and_mark_orphaned_attempts_in_tx!(repo, run.id, now_utc, opts)
            turn_ids = collect_and_mark_uncertain_turns_in_tx!(repo, run.id, now_utc)
            reserved_turn_ids = collect_orphaned_reserved_turns_in_tx!(repo, run.id, opts)

            {fetch_actions, publish_actions} =
              UncertainActions.collect_and_mark_uncertain_actions_in_tx!(
                repo,
                run.id,
                now_utc
              )

            active_ids = if run.status in @active_run_statuses, do: [run.id], else: []

            {:ok,
             %{
               run_id: run.id,
               active_run_ids: active_ids,
               released_locks: released_locks,
               attempt_ids: attempt_ids,
               turn_ids: turn_ids,
               reserved_turn_ids: reserved_turn_ids,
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

  def reconcile_crashed_attempt(attempt_id, opts \\ []) when is_binary(attempt_id) do
    repo = Keyword.get(opts, :repo, Repo)

    Persistence.with_optional_dynamic_repo(
      repo,
      Keyword.get(opts, :dynamic_repo),
      fn ->
        do_reconcile_crashed_attempt(repo, attempt_id, opts)
      end
    )
  end

  defp do_reconcile_crashed_attempt(repo, attempt_id, opts) do
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)
    cli_opts = Keyword.take(opts, [:git_bin, :timeout_ms, :env])

    with {:ok, attempt, task, run, project} <-
           Persistence.load_attempt_context(repo, attempt_id) do
      cond do
        attempt.reconciliation_status in ["reconciled_clean", "reconciled_discarded"] or
            attempt.outcome_status == "completed_valid" ->
          {:ok, %{outcome: :already_reconciled, attempt: attempt, task: task}}

        task.kind == "edit" and is_binary(attempt.worktree_path) and attempt.worktree_path != "" ->
          EditAttempts.reconcile_crashed_edit_attempt(
            repo,
            attempt,
            task,
            run,
            project,
            now_utc,
            cli_opts,
            opts,
            broadcast?
          )

        true ->
          ExternalActions.reconcile_crashed_non_edit_attempt(
            repo,
            attempt,
            task,
            run,
            now_utc,
            broadcast?
          )
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Phase Execution Helpers
  # ---------------------------------------------------------------------------

  defp run_reconciliation_phases(plan, boot_id, opts) do
    repo = Keyword.get(opts, :repo, Repo)

    # Phase D FIRST: Reconcile connector_fetch actions ('planned', 'in_flight', 'uncertain_needs_reconcile')
    # via durable receipt first (dispatching 'planned' fetches once if crashed pre-dispatch; 0 duplicate fetches!)
    reconciled_fetches =
      Enum.map(plan.fetch_actions, fn action ->
        {action.id, ExternalActions.reconcile_connector_fetch_action(action, opts)}
      end)

    # Phase E BEFORE Phase B: Reconcile git_create_pr / git_push_branch actions via find_existing_pr
    # BEFORE generic crashed-attempt reconciliation so provider-accepted PRs aren't clobbered as worker_crashed!
    reconciled_publishes =
      Enum.map(plan.publish_actions, fn action ->
        {action.id, Publishing.reconcile_external_publish_action(action, opts)}
      end)

    # Skip Phase B for any attempt already finalized/resolved or held by Phase D / Phase E
    handled_attempt_ids =
      (plan.fetch_actions ++ plan.publish_actions)
      |> Enum.map(& &1.attempt_id)
      |> Enum.filter(&is_binary/1)
      |> MapSet.new()

    # Phase B: Reconcile remaining orphaned / crashed attempts
    reconciled_attempts =
      plan.attempt_ids
      |> Enum.reject(&MapSet.member?(handled_attempt_ids, &1))
      |> Enum.map(fn attempt_id ->
        {attempt_id, reconcile_crashed_attempt(attempt_id, opts)}
      end)

    # Phase C: Reconcile uncertain Opus turns & release orphaned 'reserved' Opus turns
    reconcile_turn_fn = Keyword.get(opts, :reconcile_turn_fn, &Budget.reconcile_uncertain_turn/2)

    reconciled_turns =
      Enum.map(plan.turn_ids, fn reservation_id ->
        turn_opts = Keyword.take(opts, [:repo, :now_utc, :broadcast])
        {reservation_id, reconcile_turn_fn.(reservation_id, turn_opts)}
      end)

    release_turn_fn = Keyword.get(opts, :release_turn_fn, &Budget.release_unused_reservation/2)

    released_reserved_turns =
      Enum.map(Map.get(plan, :reserved_turn_ids, []), fn reservation_id ->
        turn_opts =
          opts
          |> Keyword.take([:repo, :now_utc, :broadcast])
          |> Keyword.put_new(:actor, "reconciler")
          |> Keyword.put_new(:reason, "orphaned_reserved_turn_reconciled")

        {reservation_id, release_turn_fn.(reservation_id, turn_opts)}
      end)

    # Phase F: Sweep orphaned worktree directories under <state_dir>/worktrees whose attempts are already terminal
    swept_worktrees =
      Worktrees.sweep_orphaned_worktrees(
        repo,
        Map.get(plan, :run_id),
        opts
      )

    {:ok,
     %{
       boot_id: boot_id,
       active_run_ids: plan.active_run_ids,
       released_locks: plan.released_locks,
       reconciled_attempts: reconciled_attempts,
       reconciled_turns: reconciled_turns,
       released_reserved_turns: released_reserved_turns,
       reconciled_fetches: reconciled_fetches,
       reconciled_publishes: reconciled_publishes,
       swept_worktrees: swept_worktrees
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
              is_binary(current_owner_run_id) and
                  MapSet.member?(active_id_set, current_owner_run_id) ->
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
        if not Persistence.worker_alive?(owner_attempt_id, opts) do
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
      if not Persistence.worker_alive?(owner_attempt_id, opts) do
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
      |> Persistence.maybe_filter_run(run_id_or_nil)
      |> where(
        [a],
        a.outcome_status in ["in_progress", "needs_reconciliation"] or
          a.reconciliation_status == "pending"
      )
      |> order_by([a], asc: a.started_at)
      |> repo.all()

    orphans =
      Enum.reject(candidates, fn a ->
        Persistence.worker_alive?(a.id, opts)
      end)

    now_iso = Validations.iso8601_usec(now_utc)

    Enum.map(orphans, fn attempt ->
      if attempt.outcome_status == "in_progress" do
        next_recon =
          if is_binary(attempt.worktree_path) and attempt.worktree_path != "",
            do: "pending",
            else: "none"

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
      |> Persistence.maybe_filter_run(run_id_or_nil)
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

  defp collect_orphaned_reserved_turns_in_tx!(repo, run_id_or_nil, opts) do
    BudgetReservation
    |> Persistence.maybe_filter_run(run_id_or_nil)
    |> where([b], b.status == "reserved")
    |> order_by([b], asc: b.inserted_at)
    |> repo.all()
    |> Enum.reject(fn res ->
      is_binary(res.attempt_id) and
        Persistence.worker_alive?(res.attempt_id, opts)
    end)
    |> Enum.map(& &1.id)
  end
end
