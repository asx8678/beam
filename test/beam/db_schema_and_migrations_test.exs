defmodule Beam.DbSchemaAndMigrationsTest do
  use Beam.DataCase, async: false

  alias Beam.{Events, Repo}

  alias Beam.Schemas.{
    ArtifactRecord,
    BudgetReservation,
    CommandReceipt,
    CreditLedgerEntry,
    EvidenceItem,
    ExternalAction,
    PendingDecision,
    PlanRevision,
    Project,
    ResourceLock,
    Run,
    RunEvent,
    TaskAttempt,
    TaskDependency,
    TaskWriteReservation,
    Validations
  }

  alias Beam.Schemas.Task, as: OrchTask

  @base_sha String.duplicate("a", 40)
  @head_sha String.duplicate("b", 40)
  @cand_sha String.duplicate("c", 40)
  @env_digest String.duplicate("e", 64)
  @inputs_digest String.duplicate("1", 64)
  @binding_digest String.duplicate("2", 64)
  @req_digest String.duplicate("3", 64)
  @sha256_zero String.duplicate("0", 64)

  defp insert_project!(attrs \\ %{}) do
    defaults = %{
      name: "proj-#{System.unique_integer([:positive, :monotonic])}",
      repo_url: "https://github.com/acme/shop.git"
    }

    %Project{}
    |> Project.changeset(Map.merge(defaults, attrs))
    |> Repo.insert!()
  end

  defp insert_run!(project, attrs \\ %{}) do
    now = Validations.utc_now_usec()

    defaults = %{
      project_id: project.id,
      mode: "goal",
      goal: "Investigate checkout latency",
      read_only_mode: false,
      base_commit_sha: @base_sha,
      head_commit_sha: @head_sha,
      environment_digest: @env_digest,
      status: "running",
      credit_limit_micros: 5_000_000,
      time_limit_sec: 3600,
      deadline_at: DateTime.add(now, 3600, :second),
      policy_version_snapshot: project.policy_version
    }

    %Run{}
    |> Run.changeset(Map.merge(defaults, attrs))
    |> Repo.insert!()
  end

  defp insert_plan_revision!(run, attrs \\ %{}) do
    defaults = %{
      run_id: run.id,
      revision_number: 1,
      based_on_revision: 0,
      kind: "initial",
      planner_model: "haiku_5_5",
      planner_effort: "default",
      reason: "Initial investigation plan",
      requested_workers: 2,
      proposal_json: ~s({"based_on_revision":0,"tasks":[]}),
      status: "accepted"
    }

    %PlanRevision{}
    |> PlanRevision.changeset(Map.merge(defaults, attrs))
    |> Repo.insert!()
  end

  defp insert_task!(run, plan_rev, attrs) do
    key = "task-#{System.unique_integer([:positive, :monotonic])}"

    defaults = %{
      run_id: run.id,
      plan_revision_id: plan_rev.id,
      logical_key: key,
      kind: "investigate",
      objective: "Inspect service consumers",
      expected_deliverable: "Cited list of consumers",
      worker_profile: "haiku_read_only",
      requires_worktree: false,
      write_paths_json: "[]",
      query_fingerprint: Validations.sha256_hex("fp:#{key}"),
      status: "ready"
    }

    %OrchTask{}
    |> OrchTask.changeset(Map.merge(defaults, attrs))
    |> Repo.insert!()
  end

  describe "migrations, tables, foreign keys, and pre-seeded locks" do
    @tag :wal_db
    test "all migrations create the expected tables, 3 pre-seeded locks, and pass PRAGMA foreign_key_check" do
      with_wal_db(fn _repo_pid ->
        %{rows: table_rows} =
          Repo.query!(
            """
            SELECT name FROM sqlite_master
            WHERE type = 'table'
              AND name NOT LIKE 'sqlite_%'
              AND name != 'schema_migrations'
            ORDER BY name ASC
            """,
            []
          )

        tables = Enum.map(table_rows, fn [name] -> name end)

        expected_tables =
          Enum.sort([
            "acp_sessions",
            "artifact_records",
            "budget_reservations",
            "command_receipts",
            "credit_ledger_entries",
            "evidence_items",
            "external_actions",
            "pending_decisions",
            "plan_revisions",
            "projects",
            "resource_locks",
            "run_events",
            "runs",
            "task_attempts",
            "task_dependencies",
            "task_write_reservations",
            "tasks"
          ])

        assert tables == expected_tables

        # Verify plan_revisions gained budget_reservation_id in migration 008
        %{rows: pr_cols} = Repo.query!("PRAGMA table_info(plan_revisions)", [])
        pr_col_names = Enum.map(pr_cols, fn row -> Enum.at(row, 1) end)
        assert "budget_reservation_id" in pr_col_names

        # Verify pre-seeded resource_locks
        locks =
          ResourceLock
          |> order_by([l], asc: l.lock_name)
          |> Repo.all()
          |> Enum.map(& &1.lock_name)

        assert locks == ["active_run_slot", "git_integration_slot", "sandbox_slot"]

        # Verify PRAGMA foreign_key_check is completely clean
        assert %{rows: []} = Repo.query!("PRAGMA foreign_key_check", [])
      end)
    end
  end

  describe "SQLite CHECK constraints and append-only trigger" do
    test "tasks enforces edit requires write_paths & worktree while investigate allows [] and requires_worktree=0" do
      project = insert_project!()
      run = insert_run!(project)
      rev = insert_plan_revision!(run)

      # Investigate with empty write_paths and requires_worktree = false succeeds
      inv_task =
        insert_task!(run, rev, %{
          kind: "investigate",
          write_paths_json: "[]",
          requires_worktree: false
        })

      assert inv_task.requires_worktree == false
      assert inv_task.write_paths_json == "[]"

      # Edit with non-empty write_paths and requires_worktree = true succeeds
      edit_task =
        insert_task!(run, rev, %{
          kind: "edit",
          worker_profile: "haiku_edit",
          requires_worktree: true,
          write_paths_json: ~s(["lib/checkout.ex"])
        })

      assert edit_task.requires_worktree == true

      # DB-level CHECK rejects edit task with empty write_paths_json = '[]'
      now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

      assert_raise Exqlite.Error, ~r/CHECK constraint failed/i, fn ->
        Repo.query!(
          """
          INSERT INTO tasks (
            id, run_id, plan_revision_id, logical_key, kind, objective,
            expected_deliverable, worker_profile, requires_worktree, write_paths_json,
            query_fingerprint, inserted_at, updated_at
          ) VALUES (?1, ?2, ?3, 'bad-edit', 'edit', 'obj', 'deliv', 'haiku_edit', 1, '[]', ?4, ?5, ?5)
          """,
          [Validations.uuid7(), run.id, rev.id, Validations.sha256_hex("bad-edit"), now_iso]
        )
      end

      # DB-level CHECK rejects investigate task with requires_worktree = 1
      assert_raise Exqlite.Error, ~r/CHECK constraint failed/i, fn ->
        Repo.query!(
          """
          INSERT INTO tasks (
            id, run_id, plan_revision_id, logical_key, kind, objective,
            expected_deliverable, worker_profile, requires_worktree, write_paths_json,
            query_fingerprint, inserted_at, updated_at
          ) VALUES (?1, ?2, ?3, 'bad-inv', 'investigate', 'obj', 'deliv', 'haiku_read_only', 1, '[]', ?4, ?5, ?5)
          """,
          [Validations.uuid7(), run.id, rev.id, Validations.sha256_hex("bad-inv"), now_iso]
        )
      end

      # Changeset also rejects edit with empty write_paths
      bad_cs =
        OrchTask.changeset(%OrchTask{}, %{
          run_id: run.id,
          plan_revision_id: rev.id,
          logical_key: "bad-edit-cs",
          kind: "edit",
          objective: "obj",
          expected_deliverable: "deliv",
          worker_profile: "haiku_edit",
          requires_worktree: false,
          write_paths_json: "[]",
          query_fingerprint: Validations.sha256_hex("bad-edit-cs")
        })

      refute bad_cs.valid?
      assert errors_on(bad_cs)[:requires_worktree]
      assert errors_on(bad_cs)[:write_paths_json]
    end

    test "runs, pending_decisions, task_write_reservations, and artifact_records enforce SQLite CHECKs" do
      project = insert_project!()
      now = Validations.utc_now_usec()
      now_iso = Validations.iso8601_usec(now)
      deadline_iso = Validations.iso8601_usec(DateTime.add(now, 600, :second))

      # pr_review with read_only_mode = 0 rejected at DB level
      assert_raise Exqlite.Error, ~r/CHECK constraint failed/i, fn ->
        Repo.query!(
          """
          INSERT INTO runs (
            id, project_id, mode, goal, read_only_mode, base_commit_sha, head_commit_sha,
            environment_digest, status, credit_limit_micros, deadline_at,
            policy_version_snapshot, inserted_at, updated_at
          ) VALUES (?1, ?2, 'pr_review', 'Review PR', 0, ?3, ?4, ?5, 'running', 1000, ?6, 1, ?7, ?7)
          """,
          [
            Validations.uuid7(),
            project.id,
            @base_sha,
            @head_sha,
            @env_digest,
            deadline_iso,
            now_iso
          ]
        )
      end

      run = insert_run!(project, %{opus_turn_allowance: 1, opus_turns_spent: 1})

      # opus_turns_reserved + opus_turns_spent > opus_turn_allowance rejected at DB level
      assert_raise Exqlite.Error, ~r/CHECK constraint failed/i, fn ->
        Repo.query!(
          "UPDATE runs SET opus_turns_reserved = 1 WHERE id = ?1",
          [run.id]
        )
      end

      # pending_decisions: policy_outcome='blocked' with status='pending' rejected at DB level
      assert_raise Exqlite.Error, ~r/CHECK constraint failed/i, fn ->
        Repo.query!(
          """
          INSERT INTO pending_decisions (
            id, run_id, decision_kind, policy_outcome, policy_version,
            base_commit_sha, candidate_commit_sha, inputs_digest, request_binding_digest,
            action_type, resource_canonical, exact_operation, what_leaves_machine,
            what_test_receives, agent_rationale, status, expires_at, inserted_at, updated_at
          ) VALUES (?1, ?2, 'test_access_fetch', 'blocked', 1, ?3, ?4, ?5, ?6,
                    'read_file', '{}', 'op', 'none', 'none', 'why', 'pending', ?7, ?8, ?8)
          """,
          [
            Validations.uuid7(),
            run.id,
            @base_sha,
            @head_sha,
            @inputs_digest,
            @req_digest,
            deadline_iso,
            now_iso
          ]
        )
      end

      # task_write_reservations rejects parent traversal '..' and absolute paths
      rev = insert_plan_revision!(run)

      edit_task =
        insert_task!(run, rev, %{
          kind: "edit",
          worker_profile: "haiku_edit",
          requires_worktree: true,
          write_paths_json: ~s(["lib/a.ex"])
        })

      assert_raise Exqlite.Error, ~r/CHECK constraint failed/i, fn ->
        Repo.query!(
          """
          INSERT INTO task_write_reservations (id, run_id, task_id, path_norm, is_active, inserted_at, updated_at)
          VALUES (?1, ?2, ?3, '../secret.txt', 0, ?4, ?4)
          """,
          [Validations.uuid7(), run.id, edit_task.id, now_iso]
        )
      end

      # artifact_records rejects byte_size > max_bytes_limit
      assert_raise Exqlite.Error, ~r/CHECK constraint failed/i, fn ->
        Repo.query!(
          """
          INSERT INTO artifact_records (
            id, run_id, artifact_kind, storage_path, content_type, sha256_digest,
            byte_size, max_bytes_limit, retention_expires_at, created_at
          ) VALUES (?1, ?2, 'sandbox_stdout', '/tmp/a', 'text/plain', ?3, 500, 100, ?4, ?5)
          """,
          [Validations.uuid7(), run.id, @sha256_zero, deadline_iso, now_iso]
        )
      end
    end

    test "run_events BEFORE UPDATE trigger enforces append-only immutability" do
      project = insert_project!()
      run = insert_run!(project)

      event =
        Events.append_event!(run.id, %{
          event_type: "run_started",
          actor: "system",
          payload: %{ok: true}
        })

      assert event.seq == 1

      assert_raise Exqlite.Error, ~r/run_events is append-only/i, fn ->
        Repo.query!(
          "UPDATE run_events SET event_type = 'tampered' WHERE id = ?1",
          [event.id]
        )
      end
    end
  end

  describe "all 16 Ecto schemas roundtrip with clean foreign_key_check" do
    test "inserting rows across all 16 schemas maintains relational integrity" do
      now = Validations.utc_now_usec()
      future = DateTime.add(now, 1800, :second)

      project = insert_project!()
      run = insert_run!(project, %{opus_turn_allowance: 2, risk_category: "critical"})
      rev = insert_plan_revision!(run)

      t1 = insert_task!(run, rev, %{logical_key: "inv_1"})

      t2 =
        insert_task!(run, rev, %{
          logical_key: "edit_1",
          kind: "edit",
          worker_profile: "haiku_edit",
          requires_worktree: true,
          write_paths_json: ["lib/shop.ex"]
        })

      dep =
        %TaskDependency{}
        |> TaskDependency.changeset(%{
          run_id: run.id,
          task_id: t2.id,
          depends_on_task_id: t1.id,
          satisfaction_mode: "completed_confirmed",
          added_in_revision: 1
        })
        |> Repo.insert!()

      assert dep.satisfaction_mode == "completed_confirmed"

      res =
        %TaskWriteReservation{}
        |> TaskWriteReservation.changeset(%{
          run_id: run.id,
          task_id: t2.id,
          path_norm: "lib/shop.ex",
          is_active: false
        })
        |> Repo.insert!()

      assert res.is_active == false

      attempt =
        %TaskAttempt{}
        |> TaskAttempt.changeset(%{
          run_id: run.id,
          task_id: t1.id,
          attempt_number: 1,
          plan_revision: 1,
          worker_node: "node@test:boot1",
          base_commit_sha: @base_sha,
          result_commit_sha: @cand_sha,
          process_status: "exited_ok",
          outcome_status: "completed_valid"
        })
        |> Repo.insert!()

      assert attempt.outcome_status == "completed_valid"

      ev =
        %EvidenceItem{}
        |> EvidenceItem.changeset(%{
          run_id: run.id,
          task_id: t1.id,
          attempt_id: attempt.id,
          evidence_kind: "verification_check",
          certainty: "confirmed",
          summary_redacted: "All checks passed",
          structured_payload_json: %{passed: 12},
          source_ref: "test/shop_test.exs:10",
          scope_description: "Checkout suite",
          commit_sha: @cand_sha,
          inputs_digest: @inputs_digest,
          environment_digest: @env_digest,
          policy_version: 1,
          composite_binding_digest: @binding_digest,
          assertions_passed: true
        })
        |> Repo.insert!()

      assert ev.assertions_passed == true

      artifact =
        %ArtifactRecord{}
        |> ArtifactRecord.changeset(%{
          run_id: run.id,
          task_id: t1.id,
          attempt_id: attempt.id,
          artifact_kind: "sandbox_stdout",
          storage_path: "/tmp/beam/stdout.log",
          content_type: "text/plain",
          sha256_digest: @sha256_zero,
          byte_size: 42,
          max_bytes_limit: 262_144,
          was_truncated: false,
          retention_expires_at: future
        })
        |> Repo.insert!()

      assert artifact.byte_size == 42

      decision =
        %PendingDecision{}
        |> PendingDecision.changeset(%{
          run_id: run.id,
          task_id: t1.id,
          attempt_id: attempt.id,
          decision_kind: "test_access_fetch",
          policy_outcome: "approval_needed",
          policy_version: 1,
          base_commit_sha: @base_sha,
          candidate_commit_sha: @head_sha,
          inputs_digest: @inputs_digest,
          request_binding_digest: @req_digest,
          action_type: "read_file",
          resource_canonical: %{path: "/checkout/order.json"},
          exact_operation: "Read /checkout/order.json",
          what_leaves_machine: "Pinned commit GET request",
          what_test_receives: "Read-only fixture file",
          agent_rationale: "Needed to reproduce checkout bug",
          status: "pending",
          expires_at: future
        })
        |> Repo.insert!()

      assert decision.status == "pending"

      ext_action =
        %ExternalAction{}
        |> ExternalAction.changeset(%{
          run_id: run.id,
          task_id: t1.id,
          attempt_id: attempt.id,
          pending_decision_id: decision.id,
          action_kind: "connector_fetch",
          idempotency_key: Validations.sha256_hex("fetch:#{decision.id}"),
          target_params_json: %{path: "/checkout/order.json"},
          status: "planned",
          stored_artifact_id: artifact.id
        })
        |> Repo.insert!()

      assert ext_action.status == "planned"

      budget_res =
        %BudgetReservation{}
        |> BudgetReservation.changeset(%{
          run_id: run.id,
          decision_id: "strat-1",
          task_id: t1.id,
          attempt_id: attempt.id,
          plan_revision: 1,
          purpose: "strategy",
          status: "reserved",
          estimated_credits_micros: 150_000
        })
        |> Repo.insert!()

      assert budget_res.model_id == "opus_5_5"

      credit_entry =
        %CreditLedgerEntry{}
        |> CreditLedgerEntry.changeset(%{
          run_id: run.id,
          task_id: t1.id,
          attempt_id: attempt.id,
          budget_reservation_id: budget_res.id,
          model_id: "opus_5_5",
          effort_level: "low",
          entry_kind: "estimate_hold",
          credits_micros: 150_000,
          metering_state: "estimated"
        })
        |> Repo.insert!()

      assert credit_entry.credits_micros == 150_000

      {:ok, receipt} =
        Events.record_command_receipt(
          "run:#{run.id}",
          "req-1",
          "pause_run",
          %{paused: true},
          run_id: run.id,
          payload: %{pause: true}
        )

      assert %CommandReceipt{outcome: "accepted"} = receipt

      event = Events.append_event!(run.id, %{event_type: "run_paused", actor: "local_owner"})
      assert %RunEvent{seq: 1} = event

      assert %{rows: []} = Repo.query!("PRAGMA foreign_key_check", [])
    end
  end

  describe "Beam.Events sequential ordering, catch-up, PubSub, and receipt dedup" do
    test "allocates gap-free monotonic seq, syncs runs.last_event_seq, lists since seq, and broadcasts post-commit" do
      project = insert_project!()
      run = insert_run!(project)

      :ok = Phoenix.PubSub.subscribe(Beam.PubSub, Events.run_topic(run.id))
      :ok = Phoenix.PubSub.subscribe(Beam.PubSub, Events.runs_index_topic())
      :ok = Phoenix.PubSub.subscribe(Beam.PubSub, Events.approvals_topic())

      {:ok, events} =
        Repo.immediate_transaction(fn ->
          e1 =
            Events.append_event!(run.id, %{
              event_type: "run_started",
              actor: "system",
              payload: %{token: "super-secret-value"}
            })

          e2 =
            Events.append_event!(run.id, %{
              event_type: "task_claimed",
              actor: "scheduler",
              payload: %{idx: 2}
            })

          e3 =
            Events.append_event!(run.id, %{
              event_type: "decision_requested",
              entity_type: "decision",
              entity_id: "dec-1",
              actor: "system"
            })

          [e1, e2, e3]
        end)

      assert Enum.map(events, & &1.seq) == [1, 2, 3]
      assert Repo.get!(Run, run.id).last_event_seq == 3

      # Verify secret payload field was redacted before persisting
      refute Enum.at(events, 0).payload_json =~ "super-secret-value"
      assert Enum.at(events, 0).payload_json =~ "[REDACTED]"

      # Reconnect catch-up windowing
      since_1 = Events.list_events_since(run.id, 1, 10)
      assert Enum.map(since_1, & &1.seq) == [2, 3]

      limited = Events.list_events_since(run.id, 0, 2)
      assert Enum.map(limited, & &1.seq) == [1, 2]

      # Broadcast post-commit
      assert :ok = Events.broadcast_after_commit(events)

      assert_receive {:run_event, %RunEvent{seq: 1, event_type: "run_started"}}
      assert_receive {:run_event, %RunEvent{seq: 2, event_type: "task_claimed"}}
      assert_receive {:run_event, %RunEvent{seq: 3, event_type: "decision_requested"}}
      assert_receive {:run_summary_updated, %{run_id: run_id_1, event_type: "run_started"}}
      assert run_id_1 == run.id

      assert_receive {:approvals_updated,
                      %{run_id: run_id_2, event_type: "decision_requested", entity_id: "dec-1"}}

      assert run_id_2 == run.id
    end

    test "record_command_receipt deduplicates identical replays and rejects payload conflicts" do
      project = insert_project!()
      run = insert_run!(project)
      scope = "run:#{run.id}"

      {:ok, r1} =
        Events.record_command_receipt(
          scope,
          "req-dup-1",
          "queue_correction",
          %{status: "queued", revision: 1},
          run_id: run.id,
          payload: %{note: "also inspect billing"}
        )

      {:replayed, r2} =
        Events.record_command_receipt(
          scope,
          "req-dup-1",
          "queue_correction",
          %{status: "queued", revision: 1},
          run_id: run.id,
          payload: %{note: "also inspect billing"}
        )

      assert r1.id == r2.id
      assert {:ok, %{"status" => "queued", "revision" => 1}} = Events.decode_receipt_response(r2)

      assert {:error, :request_id_conflict} =
               Events.record_command_receipt(
                 scope,
                 "req-dup-1",
                 "queue_correction",
                 %{status: "queued", revision: 2},
                 run_id: run.id,
                 payload: %{note: "tampered payload"}
               )

      assert Repo.aggregate(CommandReceipt, :count, :id) == 1
    end
  end

  describe "Validations.normalize_posix_path/1 path normalization & Git control protection" do
    test "strips internal '.' segments, rejects '..', and rejects .git/.gitmodules/.gitattributes case-insensitively" do
      assert {:ok, "lib/checkout/order.ex"} =
               Validations.normalize_posix_path("lib/./checkout/./order.ex")

      assert {:ok, "lib/foo.ex"} = Validations.normalize_posix_path("./lib//./foo.ex/")
      assert {:ok, "."} = Validations.normalize_posix_path("././.")

      assert {:error, :parent_traversal_not_allowed} =
               Validations.normalize_posix_path("lib/../secret.ex")

      assert {:error, :parent_traversal_not_allowed} =
               Validations.normalize_posix_path("../outside")

      assert {:error, :absolute_path_not_allowed} =
               Validations.normalize_posix_path("/etc/passwd")

      assert {:error, :git_control_path_not_allowed} =
               Validations.normalize_posix_path(".git/config")

      assert {:error, :git_control_path_not_allowed} =
               Validations.normalize_posix_path(".GIT/HEAD")

      assert {:error, :git_control_path_not_allowed} =
               Validations.normalize_posix_path("sub/.Git/hooks/pre-commit")

      assert {:error, :git_control_path_not_allowed} =
               Validations.normalize_posix_path(".gitmodules")

      assert {:error, :git_control_path_not_allowed} =
               Validations.normalize_posix_path("nested/.GitAttributes")

      # TaskWriteReservation changeset rejects unnormalized /./ and .GIT paths too
      bad_dot_cs =
        TaskWriteReservation.changeset(%TaskWriteReservation{}, %{
          run_id: Validations.uuid7(),
          task_id: Validations.uuid7(),
          path_norm: "lib/./foo.ex"
        })

      refute bad_dot_cs.valid?
      assert errors_on(bad_dot_cs)[:path_norm]

      bad_git_cs =
        TaskWriteReservation.changeset(%TaskWriteReservation{}, %{
          run_id: Validations.uuid7(),
          task_id: Validations.uuid7(),
          path_norm: "sub/.GIT/config"
        })

      refute bad_git_cs.valid?
      assert errors_on(bad_git_cs)[:path_norm]
    end
  end
end
