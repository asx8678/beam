defmodule Beam.SchedulerTest do
  use Beam.DataCase, async: false

  import ExUnit.CaptureLog

  alias Beam.{RecoveryBoot, Repo, Scheduler}
  alias Beam.Scheduler.{AdmissionController, HostPressure}

  alias Beam.Schemas.{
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

  defp seed_run!(run_overrides \\ %{}) do
    now = Validations.utc_now_usec()

    project =
      %Project{}
      |> Project.changeset(%{
        name: "sched-proj-#{System.unique_integer([:positive, :monotonic])}",
        repo_url: "https://github.com/acme/sched.git"
      })
      |> Repo.insert!()

    run =
      %Run{}
      |> Run.changeset(
        Map.merge(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "Scheduler test run",
            read_only_mode: false,
            base_commit_sha: @base_sha,
            head_commit_sha: @head_sha,
            environment_digest: @env_digest,
            status: "running",
            current_plan_revision: 1,
            credit_limit_micros: 10_000_000,
            time_limit_sec: 3600,
            deadline_at: DateTime.add(now, 3600, :second),
            policy_version_snapshot: project.policy_version
          },
          run_overrides
        )
      )
      |> Repo.insert!()

    rev =
      %PlanRevision{}
      |> PlanRevision.changeset(%{
        run_id: run.id,
        revision_number: 1,
        based_on_revision: 0,
        kind: "initial",
        planner_model: "haiku_5_5",
        planner_effort: "default",
        reason: "Initial plan",
        requested_workers: 4,
        proposal_json: ~s({"based_on_revision":0,"tasks":[]}),
        status: "accepted"
      })
      |> Repo.insert!()

    %{project: project, run: run, rev: rev}
  end

  defp insert_task!(run, rev, attrs) do
    key = Map.get(attrs, :logical_key, "t-#{System.unique_integer([:positive, :monotonic])}")
    kind = Map.get(attrs, :kind, "investigate")

    defaults =
      case kind do
        "edit" ->
          %{
            worker_profile: "haiku_edit",
            requires_worktree: true,
            write_paths_json: ~s(["lib/default.ex"])
          }

        "reproduce" ->
          %{
            worker_profile: "deterministic_sandbox",
            requires_worktree: false,
            write_paths_json: "[]",
            check_name: "repro_check"
          }

        "verify" ->
          %{
            worker_profile: "deterministic_sandbox",
            requires_worktree: false,
            write_paths_json: "[]",
            check_name: "verify_check"
          }

        "publish" ->
          %{
            worker_profile: "deterministic_git",
            requires_worktree: false,
            write_paths_json: "[]"
          }

        _ ->
          %{
            worker_profile: "haiku_read_only",
            requires_worktree: false,
            write_paths_json: "[]"
          }
      end

    task =
      %OrchTask{}
      |> OrchTask.changeset(
        Map.merge(
          Map.merge(
            %{
              run_id: run.id,
              plan_revision_id: rev.id,
              logical_key: key,
              kind: kind,
              objective: "Objective for #{key}",
              expected_deliverable: "Deliverable for #{key}",
              query_fingerprint: Validations.sha256_hex("q:#{key}:#{System.unique_integer()}"),
              status: "ready"
            },
            defaults
          ),
          attrs
        )
      )
      |> Repo.insert!()

    if kind == "edit" do
      paths =
        case attrs[:write_reservations] do
          list when is_list(list) -> list
          nil -> Jason.decode!(task.write_paths_json)
        end

      for path <- paths do
        %TaskWriteReservation{}
        |> TaskWriteReservation.changeset(%{
          run_id: run.id,
          task_id: task.id,
          path_norm: path,
          is_active: false
        })
        |> Repo.insert!()
      end
    end

    task
  end

  defp add_dependency!(run, task, upstream, mode) do
    %TaskDependency{}
    |> TaskDependency.changeset(%{
      run_id: run.id,
      task_id: task.id,
      depends_on_task_id: upstream.id,
      satisfaction_mode: mode,
      added_in_revision: 1
    })
    |> Repo.insert!()
  end

  describe "10-claimer temp-file WAL concurrency race (M1)" do
    @tag :wal_db
    test "10 concurrent claimers racing 1 ready investigate task with 0 writable paths yield exactly 1 winner" do
      with_wal_db(
        fn repo_pid ->
          %{run: run, rev: rev} = seed_run!()

          investigate =
            insert_task!(run, rev, %{
              logical_key: "inv_only",
              kind: "investigate",
              write_paths_json: "[]",
              requires_worktree: false
            })

          downstream =
            insert_task!(run, rev, %{
              logical_key: "inv_downstream",
              kind: "investigate",
              write_paths_json: "[]",
              requires_worktree: false
            })

          add_dependency!(run, downstream, investigate, "completed_confirmed")

          # Confirm zero task_write_reservations exist for investigate tasks
          assert Repo.aggregate(TaskWriteReservation, :count, :id) == 0

          # Launch 10 concurrent claimers across real pooled WAL connections
          results =
            for idx <- 1..10 do
              Task.async(fn ->
                Repo.put_dynamic_repo(repo_pid)

                Scheduler.claim_next_task(run.id,
                  admission_limit: 4,
                  worker_node: "node@test:claimer-#{idx}",
                  broadcast: false
                )
              end)
            end
            |> Task.await_many(15_000)

          winners = Enum.filter(results, &match?({:ok, _}, &1))
          noops = Enum.filter(results, &match?({:noop, :no_eligible_task}, &1))

          assert length(winners) == 1
          assert length(noops) == 9

          [{:ok, %{task: claimed_task, attempt: attempt, event: event}}] = winners
          assert claimed_task.id == investigate.id
          assert claimed_task.status == "claimed"
          assert claimed_task.attempt_count == 1
          assert claimed_task.active_attempt_id == attempt.id
          assert attempt.attempt_number == 1
          assert attempt.outcome_status == "in_progress"
          assert event.event_type == "task_claimed"
          assert event.seq == 1

          assert Repo.aggregate(TaskAttempt, :count, :id) == 1
          assert Repo.aggregate(RunEvent, :count, :id) == 1

          # Complete upstream investigate with accepted_confirmed (no Git integration needed!)
          now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

          Repo.query!(
            """
            UPDATE task_attempts
            SET process_status = 'exited_ok', outcome_status = 'completed_valid', finished_at = ?1
            WHERE id = ?2
            """,
            [now_iso, attempt.id]
          )

          Repo.query!(
            """
            UPDATE tasks
            SET status = 'completed', finding_status = 'accepted_confirmed',
                active_attempt_id = NULL, updated_at = ?1
            WHERE id = ?2
            """,
            [now_iso, investigate.id]
          )

          # Downstream completed_confirmed task is now immediately claimable
          assert {:ok, %{task: next_task}} =
                   Scheduler.claim_next_task(run.id, admission_limit: 4, broadcast: false)

          assert next_task.id == downstream.id
        end,
        pool_size: 12
      )
    end
  end

  describe "dependency satisfaction modes and accepted_unknown gating (M2)" do
    test "accepted_unknown blocks completed_confirmed downstream while unblocking completed_any_finding" do
      %{run: run, rev: rev} = seed_run!()

      upstream =
        insert_task!(run, rev, %{
          logical_key: "inv_dns",
          status: "completed",
          finding_status: "accepted_unknown"
        })

      strict_child = insert_task!(run, rev, %{logical_key: "strict_consumer", priority: 10})
      any_child = insert_task!(run, rev, %{logical_key: "fallback_reporter", priority: 20})

      add_dependency!(run, strict_child, upstream, "completed_confirmed")
      add_dependency!(run, any_child, upstream, "completed_any_finding")

      # Only completed_any_finding is eligible; completed_confirmed stays blocked
      assert {:ok, %{task: claimed}} =
               Scheduler.claim_next_task(run.id, admission_limit: 4, broadcast: false)

      assert claimed.id == any_child.id

      assert {:noop, :no_eligible_task} =
               Scheduler.claim_next_task(run.id, admission_limit: 4, broadcast: false)
    end

    test "verified_candidate requires valid passing verification_check bound to exact active commit SHA" do
      %{run: run, rev: rev} = seed_run!(%{candidate_commit_sha: @cand_sha})

      verify_task =
        insert_task!(run, rev, %{
          logical_key: "verify_checkout",
          kind: "verify",
          status: "completed",
          finding_status: "accepted_confirmed"
        })

      verify_attempt =
        %TaskAttempt{}
        |> TaskAttempt.changeset(%{
          run_id: run.id,
          task_id: verify_task.id,
          attempt_number: 1,
          plan_revision: 1,
          worker_node: "node@test:1",
          base_commit_sha: @cand_sha,
          process_status: "exited_ok",
          outcome_status: "completed_valid"
        })
        |> Repo.insert!()

      downstream = insert_task!(run, rev, %{logical_key: "post_verify_review"})
      add_dependency!(run, downstream, verify_task, "verified_candidate")

      # Without valid verification_check evidence matching @cand_sha -> blocked
      assert {:noop, :no_eligible_task} =
               Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      # Evidence bound to OLD commit (@head_sha) still blocks
      %EvidenceItem{}
      |> EvidenceItem.changeset(%{
        run_id: run.id,
        task_id: verify_task.id,
        attempt_id: verify_attempt.id,
        evidence_kind: "verification_check",
        certainty: "confirmed",
        summary_redacted: "Passed on old head",
        source_ref: "verify:old",
        scope_description: "suite",
        commit_sha: @head_sha,
        inputs_digest: @inputs_digest,
        environment_digest: @env_digest,
        policy_version: 1,
        composite_binding_digest: @binding_digest,
        assertions_passed: true,
        applicability_status: "valid"
      })
      |> Repo.insert!()

      assert {:noop, :no_eligible_task} =
               Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      # Valid passing verification_check bound to @cand_sha unblocks downstream
      %EvidenceItem{}
      |> EvidenceItem.changeset(%{
        run_id: run.id,
        task_id: verify_task.id,
        attempt_id: verify_attempt.id,
        evidence_kind: "verification_check",
        certainty: "confirmed",
        summary_redacted: "Passed on candidate",
        source_ref: "verify:cand",
        scope_description: "suite",
        commit_sha: @cand_sha,
        inputs_digest: @inputs_digest,
        environment_digest: @env_digest,
        policy_version: 1,
        composite_binding_digest: Validations.sha256_hex("cand-bind"),
        assertions_passed: true,
        applicability_status: "valid"
      })
      |> Repo.insert!()

      assert {:ok, %{task: claimed}} =
               Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      assert claimed.id == downstream.id
    end
  end

  describe "overlapping write-path serialization and > 2 concurrent read-only investigations (M5)" do
    test "claims 3+ read-only investigations concurrently while serializing overlapping edit paths" do
      %{run: run, rev: rev} = seed_run!()

      inv1 = insert_task!(run, rev, %{logical_key: "inv_1", priority: 10})
      inv2 = insert_task!(run, rev, %{logical_key: "inv_2", priority: 11})
      inv3 = insert_task!(run, rev, %{logical_key: "inv_3", priority: 12})

      edit_a =
        insert_task!(run, rev, %{
          logical_key: "edit_checkout_dir",
          kind: "edit",
          priority: 20,
          write_paths_json: ~s(["lib/checkout"])
        })

      edit_b =
        insert_task!(run, rev, %{
          logical_key: "edit_checkout_file",
          kind: "edit",
          priority: 21,
          write_paths_json: ~s(["lib/checkout/order.ex"])
        })

      edit_c =
        insert_task!(run, rev, %{
          logical_key: "edit_billing",
          kind: "edit",
          priority: 22,
          write_paths_json: ~s(["lib/billing/invoice.ex"])
        })

      # With admission_limit = 6:
      # - all 3 read-only investigations (> 2!) claim concurrently
      # - edit_a claims and activates lib/checkout reservation
      # - edit_b (lib/checkout/order.ex) is BLOCKED by prefix overlap with lib/checkout
      # - edit_c (lib/billing/invoice.ex) is non-overlapping and claims cleanly
      claimed_ids =
        for _ <- 1..5 do
          assert {:ok, %{task: t}} =
                   Scheduler.claim_next_task(run.id, admission_limit: 6, broadcast: false)

          t.id
        end

      assert claimed_ids == [inv1.id, inv2.id, inv3.id, edit_a.id, edit_c.id]

      # Next claim must NOT admit overlapping edit_b while edit_a's reservation is active
      assert {:noop, :no_eligible_task} =
               Scheduler.claim_next_task(run.id, admission_limit: 6, broadcast: false)

      # Releasing edit_a's write reservation unblocks edit_b immediately
      Repo.query!(
        "UPDATE task_write_reservations SET is_active = 0 WHERE task_id = ?1",
        [edit_a.id]
      )

      assert {:ok, %{task: t_b}} =
               Scheduler.claim_next_task(run.id, admission_limit: 6, broadcast: false)

      assert t_b.id == edit_b.id
    end
  end

  describe "safety barriers, locks, verification reservation, and credit threshold" do
    test "read_only_mode blocks edit/publish, delayed metering stops paid work, and sandbox_slot serializes verify" do
      %{run: ro_run, rev: ro_rev} = seed_run!(%{mode: "pr_review", read_only_mode: true})

      _edit =
        insert_task!(ro_run, ro_rev, %{
          logical_key: "ro_edit",
          kind: "edit",
          write_paths_json: ~s(["lib/x.ex"])
        })

      _pub = insert_task!(ro_run, ro_rev, %{logical_key: "ro_pub", kind: "publish"})

      assert {:noop, :no_eligible_task} =
               Scheduler.claim_next_task(ro_run.id, admission_limit: 2, broadcast: false)

      # Delayed metering threshold: limit 1_000_000, bps 9000 -> stop_cap 900_000
      # With 895_000 outstanding + 10_000 min_haiku_est > 900_000 -> paid blocked, deterministic_sandbox allowed
      %{run: credit_run, rev: credit_rev} =
        seed_run!(%{
          credit_limit_micros: 1_000_000,
          credit_stop_threshold_bps: 9000,
          credits_estimated_outstanding_micros: 895_000,
          metering_delayed: true
        })

      _paid_inv = insert_task!(credit_run, credit_rev, %{logical_key: "paid_inv", priority: 1})

      v1 =
        insert_task!(credit_run, credit_rev, %{
          logical_key: "verify_1",
          kind: "verify",
          priority: 50
        })

      v2 =
        insert_task!(credit_run, credit_rev, %{
          logical_key: "verify_2",
          kind: "verify",
          priority: 51
        })

      assert {:ok, %{task: claimed_v1, attempt: v1_att}} =
               Scheduler.claim_next_task(credit_run.id, admission_limit: 4, broadcast: false)

      assert claimed_v1.id == v1.id

      # sandbox_slot is now held by v1 -> v2 cannot claim while v1 holds sandbox_slot
      lock = Repo.get!(ResourceLock, "sandbox_slot")
      assert lock.owner_attempt_id == v1_att.id

      assert {:noop, :no_eligible_task} =
               Scheduler.claim_next_task(credit_run.id, admission_limit: 4, broadcast: false)

      # Expired sandbox_slot lock is released cleanly by release_expired_locks/1
      past_iso = Validations.iso8601_usec(DateTime.add(Validations.utc_now_usec(), -60, :second))

      Repo.query!(
        "UPDATE resource_locks SET lease_expires_at = ?1 WHERE lock_name = 'sandbox_slot'",
        [past_iso]
      )

      assert {:ok, ["sandbox_slot"]} = Scheduler.release_expired_locks()
      assert Repo.get!(ResourceLock, "sandbox_slot").owner_attempt_id == nil

      # Now v2 claims cleanly
      assert {:ok, %{task: claimed_v2}} =
               Scheduler.claim_next_task(credit_run.id, admission_limit: 4, broadcast: false)

      assert claimed_v2.id == v2.id
    end

    test "reserves 1 verification slot when admission_limit >= 2 and a verify task is ready" do
      %{run: run, rev: rev} = seed_run!()

      inv1 = insert_task!(run, rev, %{logical_key: "inv_1", priority: 10})
      _inv2 = insert_task!(run, rev, %{logical_key: "inv_2", priority: 11})
      verify = insert_task!(run, rev, %{logical_key: "ver_1", kind: "verify", priority: 50})

      # With admission_limit: 2 and a ready verify task, verify claims first into its slot
      assert {:ok, %{task: first}} =
               Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      assert first.id == verify.id

      # Second slot goes to inv1 (active_verify == 1 now, so non-verify cap is 2)
      assert {:ok, %{task: second}} =
               Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      assert second.id == inv1.id

      # Now at admission limit 2
      assert {:noop, :at_admission_limit} =
               Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
    end

    test "blocks tasks with pending decisions, uncertain external actions, or pending reconciliation" do
      %{run: run, rev: rev} = seed_run!()
      now = Validations.utc_now_usec()
      future = DateTime.add(now, 600, :second)

      t_dec = insert_task!(run, rev, %{logical_key: "blocked_by_dec"})
      t_ext = insert_task!(run, rev, %{logical_key: "blocked_by_ext"})
      t_rec = insert_task!(run, rev, %{logical_key: "blocked_by_rec"})

      %PendingDecision{}
      |> PendingDecision.changeset(%{
        run_id: run.id,
        task_id: t_dec.id,
        decision_kind: "test_access_fetch",
        policy_outcome: "approval_needed",
        policy_version: 1,
        base_commit_sha: @base_sha,
        candidate_commit_sha: @head_sha,
        inputs_digest: @inputs_digest,
        request_binding_digest: Validations.sha256_hex("dec-block"),
        action_type: "read_file",
        resource_canonical: %{path: "/f.json"},
        exact_operation: "Read /f.json",
        what_leaves_machine: "GET",
        what_test_receives: "Fixture",
        agent_rationale: "Need file",
        status: "pending",
        expires_at: future
      })
      |> Repo.insert!()

      consumed_dec =
        %PendingDecision{}
        |> PendingDecision.changeset(%{
          run_id: run.id,
          task_id: t_ext.id,
          decision_kind: "test_access_fetch",
          policy_outcome: "approval_needed",
          policy_version: 1,
          base_commit_sha: @base_sha,
          candidate_commit_sha: @head_sha,
          inputs_digest: @inputs_digest,
          request_binding_digest: Validations.sha256_hex("dec-ext"),
          action_type: "read_file",
          resource_canonical: %{path: "/g.json"},
          exact_operation: "Read /g.json",
          what_leaves_machine: "GET",
          what_test_receives: "Fixture",
          agent_rationale: "Need file",
          status: "approved_consumed",
          expires_at: future
        })
        |> Repo.insert!()

      %ExternalAction{}
      |> ExternalAction.changeset(%{
        run_id: run.id,
        task_id: t_ext.id,
        pending_decision_id: consumed_dec.id,
        action_kind: "connector_fetch",
        idempotency_key: Validations.sha256_hex("ext-uncertain"),
        target_params_json: %{path: "/g.json"},
        status: "uncertain_needs_reconcile"
      })
      |> Repo.insert!()

      %TaskAttempt{}
      |> TaskAttempt.changeset(%{
        run_id: run.id,
        task_id: t_rec.id,
        attempt_number: 1,
        plan_revision: 1,
        worker_node: "node@old:boot",
        base_commit_sha: @base_sha,
        process_status: "reconciled_orphan",
        outcome_status: "needs_reconciliation",
        reconciliation_status: "pending"
      })
      |> Repo.insert!()

      assert {:noop, :no_eligible_task} =
               Scheduler.claim_next_task(run.id, admission_limit: 4, broadcast: false)
    end
  end

  describe "AdmissionController scaling, 429 backoff, memory pressure, and verify reservation (M5)" do
    test "starts conservatively at 2 and scales > 2 up to configured max on clean completions" do
      ctrl =
        AdmissionController.new(
          initial_concurrency: 2,
          configured_max_workers: 5,
          schedulers_online: 8,
          ramp_step_completions: 2
        )

      assert AdmissionController.admission_limit(ctrl) == 2

      # 1 completion is not enough yet
      ctrl = AdmissionController.on_clean_completion(ctrl, now_ms: 100)
      assert AdmissionController.admission_limit(ctrl) == 2

      # 2nd clean completion ramps to 3 (> 2!)
      ctrl = AdmissionController.on_clean_completion(ctrl, now_ms: 200)
      assert AdmissionController.admission_limit(ctrl) == 3

      # Ramp further to 4 and cap at 5
      ctrl =
        ctrl
        |> AdmissionController.on_clean_completion(now_ms: 300)
        |> AdmissionController.on_clean_completion(now_ms: 400)

      assert AdmissionController.admission_limit(ctrl) == 4

      ctrl =
        ctrl
        |> AdmissionController.on_clean_completion(now_ms: 500)
        |> AdmissionController.on_clean_completion(now_ms: 600)
        |> AdmissionController.on_clean_completion(now_ms: 700)
        |> AdmissionController.on_clean_completion(now_ms: 800)

      assert AdmissionController.admission_limit(ctrl) == 5
    end

    test "429 throttle halves cap, blocks ramp during cooldown, and recovers after cooldown" do
      ctrl =
        AdmissionController.new(
          initial_concurrency: 4,
          configured_max_workers: 4,
          schedulers_online: 8,
          ramp_step_completions: 2,
          base_cooldown_ms: 2_000
        )

      assert AdmissionController.admission_limit(ctrl, now_ms: 1_000) == 4

      # First 429 halves 4 -> 2 with 2000ms cooldown
      ctrl = AdmissionController.on_throttle(ctrl, now_ms: 1_000)
      policy = AdmissionController.compute_policy(ctrl, now_ms: 1_500)
      assert policy.admission_limit == 2
      assert policy.in_cooldown == true
      assert policy.backpressure_state == :throttled

      # Clean completions DURING cooldown do not recover cap
      ctrl =
        ctrl
        |> AdmissionController.on_clean_completion(now_ms: 1_600)
        |> AdmissionController.on_clean_completion(now_ms: 1_700)

      assert AdmissionController.admission_limit(ctrl, now_ms: 1_800) == 2

      # Second 429 halves 2 -> 1 (floor 1) with exponential 4000ms cooldown
      ctrl = AdmissionController.on_throttle(ctrl, now_ms: 2_000)
      assert AdmissionController.admission_limit(ctrl, now_ms: 2_500) == 1
      assert AdmissionController.in_cooldown?(ctrl, 5_999) == true
      assert AdmissionController.in_cooldown?(ctrl, 6_000) == false

      # After cooldown expires, clean completions gradually recover 1 -> 2 -> 3
      ctrl =
        ctrl
        |> AdmissionController.on_clean_completion(now_ms: 6_100)
        |> AdmissionController.on_clean_completion(now_ms: 6_200)

      assert AdmissionController.admission_limit(ctrl, now_ms: 6_300) == 2
    end

    test "host memory pressure steps down on :elevated, pauses on :critical, and reserves verification slot" do
      ctrl =
        AdmissionController.new(
          initial_concurrency: 4,
          configured_max_workers: 4,
          schedulers_online: 8
        )

      # Verification slot reserved when limit >= 2 and verify task ready
      policy = AdmissionController.compute_policy(ctrl, has_ready_verify: true, active_verify: 0)
      assert policy.admission_limit == 4
      assert policy.reserved_verify_slots == 1
      assert policy.effective_non_verify_cap == 3
      assert policy.backpressure_state == :verification_slot_reserved

      # Elevated memory pressure halves 4 -> 2
      ctrl = AdmissionController.on_host_pressure(ctrl, :elevated)

      elev_policy =
        AdmissionController.compute_policy(ctrl, has_ready_verify: true, active_verify: 0)

      assert elev_policy.admission_limit == 2
      assert elev_policy.reserved_verify_slots == 1
      assert elev_policy.effective_non_verify_cap == 1
      assert elev_policy.backpressure_state == :memory_capped

      # Critical OOM pressure halts admissions to 0
      ctrl = AdmissionController.on_host_pressure(ctrl, :critical)

      crit_policy =
        AdmissionController.compute_policy(ctrl, has_ready_verify: true, active_verify: 0)

      assert crit_policy.admission_limit == 0
      assert crit_policy.reserved_verify_slots == 0
      assert crit_policy.backpressure_state == :critical_paused

      # Returning to :healthy resumes safely at floor 1 and can ramp back up
      ctrl = AdmissionController.on_host_pressure(ctrl, :healthy)
      assert AdmissionController.admission_limit(ctrl) == 1
    end

    test "HostPressure reads BEAM metrics and respects overrides; Scheduler GenServer tracks live state" do
      on_exit(fn -> HostPressure.clear_override() end)

      live_sample = HostPressure.sample()
      assert live_sample.level in [:healthy, :elevated, :critical]
      assert is_integer(live_sample.total_memory_bytes) and live_sample.total_memory_bytes > 0

      HostPressure.set_override(:elevated)
      assert HostPressure.pressure_level() == :elevated

      {:ok, pid} =
        Scheduler.start_link(
          name: nil,
          enable_tick: false,
          initial_concurrency: 4,
          configured_max_workers: 4,
          schedulers_online: 8
        )

      assert Scheduler.status(pid).admission_limit == 4

      # Sample elevated host pressure via GenServer -> halves 4 -> 2
      sampled = Scheduler.sample_host_pressure(pid)
      assert sampled.admission_limit == 2
      assert sampled.sample.level == :elevated

      # Throttle via GenServer -> halves 2 -> 1
      throttled = Scheduler.report_throttle(pid, now_ms: 10_000)
      assert throttled.admission_limit == 1
      assert throttled.backpressure_state == :throttled

      GenServer.stop(pid)
    end
  end

  describe "per-profile credit cap, task budget cap, sandbox_slot check, lease renewal & synchronous RecoveryBoot" do
    test "enforces per-profile est_credits against stop_cap and enforces task.budget_cap_micros at claim time" do
      # Limit 1_000_000, bps 9000, metering_delayed: true -> stop_cap = 900_000
      # Outstanding 888_000 -> remaining headroom = 12_000 (fits haiku_read_only=10_000, exceeds haiku_edit=15_000)
      %{run: run, rev: rev} =
        seed_run!(%{
          credit_limit_micros: 1_000_000,
          credit_stop_threshold_bps: 9000,
          credits_estimated_outstanding_micros: 888_000,
          metering_delayed: true
        })

      _high_cost_edit =
        insert_task!(run, rev, %{
          logical_key: "edit_too_expensive",
          kind: "edit",
          priority: 1,
          write_paths_json: ~s(["lib/a.ex"])
        })

      _tiny_cap_inv =
        insert_task!(run, rev, %{
          logical_key: "inv_over_task_cap",
          kind: "investigate",
          priority: 2,
          budget_cap_micros: 5_000
        })

      affordable_inv =
        insert_task!(run, rev, %{
          logical_key: "inv_affordable",
          kind: "investigate",
          priority: 3,
          budget_cap_micros: 10_000
        })

      # Skips haiku_edit (15k > 12k headroom) and inv_over_task_cap (10k > 5k budget_cap_micros), claims inv_affordable!
      assert {:ok, %{task: claimed}} =
               Scheduler.claim_next_task(run.id, admission_limit: 4, broadcast: false)

      assert claimed.id == affordable_inv.id

      # Remaining headroom is now 2_000 -> no more paid tasks claimable
      assert {:noop, :no_eligible_task} =
               Scheduler.claim_next_task(run.id, admission_limit: 4, broadcast: false)
    end

    test "has_ready_verify_task? checks sandbox_slot availability and renew_lock_lease extends lease & heartbeat" do
      %{run: run, rev: rev} = seed_run!()

      inv1 = insert_task!(run, rev, %{logical_key: "inv_a", priority: 10})
      inv2 = insert_task!(run, rev, %{logical_key: "inv_b", priority: 11})

      _verify =
        insert_task!(run, rev, %{logical_key: "ver_blocked_by_slot", kind: "verify", priority: 50})

      # Hold sandbox_slot externally (e.g. an edit integration holds sandbox_slot)
      now = Validations.utc_now_usec()
      now_iso = Validations.iso8601_usec(now)
      exp_iso = Validations.iso8601_usec(DateTime.add(now, 60, :second))

      holder_attempt =
        %TaskAttempt{}
        |> TaskAttempt.changeset(%{
          run_id: run.id,
          task_id: inv1.id,
          attempt_number: 99,
          plan_revision: 1,
          worker_node: "integrator:1",
          base_commit_sha: @base_sha,
          process_status: "exited_ok",
          outcome_status: "completed_valid",
          heartbeat_at: DateTime.add(now, -30, :second)
        })
        |> Repo.insert!()

      Repo.query!(
        """
        UPDATE resource_locks
        SET owner_run_id = ?1, owner_attempt_id = ?2, owner_token = 'int-tok', acquired_at = ?3, lease_expires_at = ?4
        WHERE lock_name = 'sandbox_slot'
        """,
        [run.id, holder_attempt.id, now_iso, exp_iso]
      )

      # Because sandbox_slot is held, verify cannot run -> both admission_limit=2 slots are available to investigations!
      assert {:ok, %{task: c1}} =
               Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      assert {:ok, %{task: c2}} =
               Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      assert Enum.sort([c1.id, c2.id]) == Enum.sort([inv1.id, inv2.id])

      # renew_lock_lease extends lease_expires_at and refreshes task_attempts.heartbeat_at
      future_now = DateTime.add(now, 20, :second)

      assert :ok =
               Scheduler.renew_lock_lease("sandbox_slot", holder_attempt.id,
                 lease_ttl_sec: 300,
                 now_utc: future_now
               )

      renewed_lock = Repo.get!(ResourceLock, "sandbox_slot")

      assert DateTime.compare(renewed_lock.lease_expires_at, DateTime.add(now, 300, :second)) ==
               :gt

      renewed_att = Repo.get!(TaskAttempt, holder_attempt.id)
      assert renewed_att.heartbeat_at == future_now

      # Wrong owner cannot renew lock
      assert {:error, :lock_not_owned} =
               Scheduler.renew_lock_lease("sandbox_slot", "wrong-attempt-id")
    end

    @tag :wal_db
    test "synchronous RecoveryBoot fails boot on error, gates Scheduler ticks until ready, and ticks expire stale approvals" do
      with_wal_db(fn repo_pid ->
        %{run: run, rev: rev} = seed_run!()
        task = insert_task!(run, rev, %{logical_key: "tick_claimed_inv", priority: 10})

        # Insert an already-expired pending_decision on a separate task
        blocked_task =
          insert_task!(run, rev, %{logical_key: "expiring_task", status: "awaiting_approval"})

        past = DateTime.add(Validations.utc_now_usec(), -120, :second)

        expired_dec =
          %PendingDecision{}
          |> PendingDecision.changeset(%{
            run_id: run.id,
            task_id: blocked_task.id,
            decision_kind: "scope_expansion",
            policy_outcome: "approval_needed",
            policy_version: 1,
            base_commit_sha: @base_sha,
            candidate_commit_sha: @head_sha,
            inputs_digest: @inputs_digest,
            request_binding_digest: Validations.sha256_hex("expired-tick-dec"),
            action_type: "scope_expansion",
            resource_canonical: %{},
            exact_operation: "Expand scope",
            what_leaves_machine: "None",
            what_test_receives: "None",
            agent_rationale: "Need scope",
            status: "pending",
            expires_at: past
          })
          |> Repo.insert!()

        # 1. Synchronous RecoveryBoot fails boot ({:error, reason}) when reconcile fails
        Process.flag(:trap_exit, true)

        log =
          capture_log(fn ->
            assert {:error, :simulated_reconcile_failure} =
                     RecoveryBoot.start_link(
                       name: nil,
                       reconcile_fn: fn _opts -> {:error, :simulated_reconcile_failure} end
                     )
          end)

        assert log =~ "simulated_reconcile_failure"

        # 2. Scheduler starts with ticks disabled by default until RecoveryBoot signals enable_ticks/1
        parent = self()

        {:ok, sched_pid} =
          Scheduler.start_link(
            name: nil,
            dynamic_repo: repo_pid,
            tick_interval_ms: 40,
            enable_tick: false,
            dispatch_fn: fn claimed -> send(parent, {:tick_dispatched, claimed.task.id}) end
          )

        assert Scheduler.status(sched_pid).enable_tick == false
        refute_receive {:tick_dispatched, _}, 120

        # 3. Booting RecoveryBoot synchronously reconciles and enables Scheduler ticks
        {:ok, boot_pid} =
          RecoveryBoot.start_link(
            name: nil,
            dynamic_repo: repo_pid,
            boot_runs: false,
            scheduler: sched_pid
          )

        assert RecoveryBoot.status(boot_pid).status == :ready
        assert Scheduler.status(sched_pid).enable_tick == true

        # Scheduler tick claims runnable task AND expires stale pending_decision
        task_id = task.id
        assert_receive {:tick_dispatched, ^task_id}, 2_000
        assert Repo.get!(PendingDecision, expired_dec.id).status == "expired"
        assert Repo.get!(OrchTask, blocked_task.id).status == "blocked"

        GenServer.stop(boot_pid)
        GenServer.stop(sched_pid)
      end)
    end
  end
end
