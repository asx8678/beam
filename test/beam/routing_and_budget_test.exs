defmodule Beam.RoutingAndBudgetTest do
  use Beam.DataCase, async: false

  alias Beam.{Auth, Budget, Events, Repo}
  alias Beam.ACP.Client.Mismatch
  alias Beam.ACP.UsageReport
  alias Beam.Auth.LocalSession
  alias Beam.Routing.{Policy, RiskEngine}

  alias Beam.Schemas.{
    BudgetReservation,
    CreditLedgerEntry,
    EvidenceItem,
    PendingDecision,
    PlanRevision,
    Project,
    Run,
    RunEvent,
    TaskAttempt,
    Validations
  }

  alias Beam.Schemas.Task, as: OrchTask

  @base_sha String.duplicate("a", 40)
  @head_sha String.duplicate("b", 40)
  @cand_sha_1 String.duplicate("c", 40)
  @cand_sha_2 String.duplicate("d", 40)
  @env_digest String.duplicate("e", 64)
  @inputs_digest String.duplicate("1", 64)
  @binding_digest String.duplicate("2", 64)

  defp authorized_operator do
    {:ok, _} = LocalSession.ensure_initialized()
    token = LocalSession.read_operator_token()
    {:ok, operator} = Auth.authenticate_token(token)
    operator
  end

  defp seed_run!(run_overrides) do
    now = Validations.utc_now_usec()

    project =
      %Project{}
      |> Project.changeset(%{
        name: "budget-proj-#{System.unique_integer([:positive, :monotonic])}",
        repo_url: "https://github.com/acme/budget.git",
        risk_rules_json: %{
          "critical_paths" => ["terraform/alb/*", "lib/auth/*"],
          "shared_resources" => ["packages/shared-core/*"]
        }
      })
      |> Repo.insert!()

    risk = Map.get(run_overrides, :risk_category, "routine")
    default_allowance = Policy.base_opus_allowance(risk)

    run =
      %Run{}
      |> Run.changeset(
        Map.merge(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "Routing and budget test run",
            read_only_mode: false,
            base_commit_sha: @base_sha,
            head_commit_sha: @head_sha,
            candidate_commit_sha: @cand_sha_1,
            environment_digest: @env_digest,
            status: "running",
            risk_category: risk,
            opus_turn_allowance: default_allowance,
            opus_final_review_required: risk == "critical",
            current_plan_revision: 1,
            credit_limit_micros: 1_000_000,
            credit_stop_threshold_bps: 9000,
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
        requested_workers: 2,
        proposal_json: ~s({"based_on_revision":0,"tasks":[]}),
        status: "accepted"
      })
      |> Repo.insert!()

    %{project: project, run: run, rev: rev}
  end

  defp seed_evidence!(run, rev, attrs) do
    task =
      %OrchTask{}
      |> OrchTask.changeset(%{
        run_id: run.id,
        plan_revision_id: rev.id,
        logical_key: "ev-task-#{System.unique_integer([:positive, :monotonic])}",
        kind: "verify",
        objective: "Verify candidate",
        expected_deliverable: "Pass report",
        worker_profile: "deterministic_sandbox",
        requires_worktree: false,
        write_paths_json: "[]",
        check_name: "unit_tests",
        query_fingerprint: Validations.sha256_hex("ev-q-#{System.unique_integer()}"),
        status: "completed",
        finding_status: "accepted_confirmed"
      })
      |> Repo.insert!()

    attempt =
      %TaskAttempt{}
      |> TaskAttempt.changeset(%{
        run_id: run.id,
        task_id: task.id,
        attempt_number: 1,
        plan_revision: 1,
        worker_node: "test@local",
        base_commit_sha: run.base_commit_sha,
        process_status: "exited_ok",
        outcome_status: "completed_valid"
      })
      |> Repo.insert!()

    %EvidenceItem{}
    |> EvidenceItem.changeset(
      Map.merge(
        %{
          run_id: run.id,
          task_id: task.id,
          attempt_id: attempt.id,
          evidence_kind: "verification_check",
          certainty: "confirmed",
          summary_redacted: "Checks passed on candidate",
          source_ref: "sandbox:unit_tests",
          scope_description: "Candidate unit check",
          commit_sha: run.candidate_commit_sha || run.head_commit_sha,
          inputs_digest: @inputs_digest,
          environment_digest: @env_digest,
          policy_version: 1,
          composite_binding_digest: @binding_digest,
          assertions_passed: true,
          applicability_status: "valid"
        },
        attrs
      )
    )
    |> Repo.insert!()
  end

  describe "Routing.Policy & Routing.RiskEngine (M4)" do
    test "routine runs have 0 Opus allowance and Haiku Max is attempted first for complex planning" do
      assert Policy.base_opus_allowance("routine") == 0
      assert Policy.base_opus_allowance("complex") == 1
      assert Policy.base_opus_allowance("critical") == 2

      {:ok, init_plan} =
        Policy.select_planner(%{phase: :initial_assessment, risk_category: "critical"})

      assert init_plan.planner == "haiku_5_5"
      assert init_plan.consumes_opus_turn == false

      {:ok, routine_plan} = Policy.select_planner(%{phase: :planning, risk_category: "routine"})
      assert routine_plan.planner == "haiku_5_5"
      assert routine_plan.consumes_opus_turn == false

      {:ok, complex_plan} =
        Policy.select_planner(%{
          phase: :discovery_expansion,
          risk_category: "complex",
          remaining_opus_turns: 1
        })

      assert complex_plan.planner == "haiku_max"
      assert complex_plan.effort == "max"
      assert complex_plan.consumes_opus_turn == false

      # After Haiku Max fails validation + 1 focused correction (2 failures), Opus 5.5 (low) is allowed
      {:ok, escalated} =
        Policy.select_planner(%{
          phase: :planning,
          risk_category: "complex",
          remaining_opus_turns: 1,
          haiku_max_failed_attempts: 2
        })

      assert escalated.planner == "opus_5_5"
      assert escalated.effort == "low"
      assert escalated.consumes_opus_turn == true
    end

    test "effort mismatch never silently spends Opus under block_and_ask or downgrade_to_haiku_standard" do
      mismatch = %Mismatch{
        reason: :effort_not_advertised,
        requested_model: "haiku_5_5",
        requested_effort: "max",
        available_efforts: ["default"]
      }

      {:block_and_ask, blocked} =
        Policy.handle_effort_mismatch("haiku_max", mismatch, "block_and_ask")

      assert blocked.consumes_opus_turn == false
      assert blocked.fallback_planner == nil
      assert blocked.action == :block_and_ask

      {:downgrade, downgraded} =
        Policy.handle_effort_mismatch("haiku_max", mismatch, "downgrade_to_haiku_standard")

      assert downgraded.consumes_opus_turn == false
      assert downgraded.fallback_planner == "haiku_5_5"
      assert downgraded.fallback_effort == "default"
      assert is_binary(downgraded.badge)

      # Opus mismatch NEVER downgrades silently even when downgrade_to_haiku_standard is configured
      opus_mismatch = %Mismatch{
        reason: :effort_not_advertised,
        requested_model: "opus_5_5",
        requested_effort: "low",
        available_efforts: ["default"]
      }

      {:block_and_ask, opus_blocked} =
        Policy.handle_effort_mismatch("opus_5_5", opus_mismatch, "downgrade_to_haiku_standard")

      assert opus_blocked.consumes_opus_turn == false
      assert opus_blocked.fallback_planner == nil
    end

    test "RiskEngine enforces deterministic Elixir rules independently of model self-assessment" do
      rules = %{
        "critical_paths" => ["terraform/alb/*"],
        "shared_resources" => ["packages/shared-core/*"]
      }

      # 1-line diff touching ALB routing cannot be downgraded by model proposing "routine"
      crit =
        RiskEngine.classify(rules, %{
          paths: ["terraform/alb/listener.tf"],
          diff_size: 1,
          proposed_risk: "routine"
        })

      assert crit.risk_category == "critical"
      assert crit.opus_turn_allowance == 2
      assert crit.opus_final_review_required == true
      assert crit.determined_by == :elixir_rules

      # Shared resource elevates to complex
      comp =
        RiskEngine.classify(rules, %{
          paths: ["packages/shared-core/format.ex"],
          proposed_risk: "routine"
        })

      assert comp.risk_category == "complex"
      assert comp.opus_turn_allowance == 1

      # Monotonic mid-run reassessment never downgrades
      re =
        RiskEngine.reassess("critical", rules, %{goal: "Update README typo", paths: ["README.md"]})

      assert re.risk_category == "critical"
      assert re.elevated? == false

      re2 =
        RiskEngine.reassess("routine", rules, %{
          findings: ["Changes IAM policy and RBAC permissions"]
        })

      assert re2.risk_category == "critical"
      assert re2.elevated? == true
    end
  end

  describe "Beam.Budget transactional invariants (M4)" do
    test "routine run rejects Opus reservation with 0 spent and 0 reserved" do
      %{run: run} = seed_run!(%{risk_category: "routine", opus_turn_allowance: 0})

      assert {:error, :opus_allowance_exhausted} =
               Budget.reserve_opus_turn(run.id, "dec-routine-1", "strategy")

      reloaded = Repo.get!(Run, run.id)
      assert reloaded.opus_turns_spent == 0
      assert reloaded.opus_turns_reserved == 0
    end

    test "pre-dispatch release_unused_reservation refunds reserved turn and records effort_mismatch" do
      %{run: run} = seed_run!(%{risk_category: "complex", opus_turn_allowance: 1})

      assert {:ok, res} = Budget.reserve_opus_turn(run.id, "dec-mismatch-1", "strategy")
      assert Repo.get!(Run, run.id).opus_turns_reserved == 1

      mismatch = %Mismatch{
        reason: :effort_not_advertised,
        requested_model: "opus_5_5",
        requested_effort: "low",
        available_efforts: ["default"]
      }

      assert {:ok, released} =
               Budget.release_unused_reservation(res.id,
                 reason: "effort_mismatch",
                 effort_mismatch: mismatch
               )

      assert released.status == "released_before_dispatch"
      reloaded = Repo.get!(Run, run.id)
      assert reloaded.opus_turns_reserved == 0
      assert reloaded.opus_turns_spent == 0
      assert reloaded.credits_estimated_outstanding_micros == 0
      assert is_binary(reloaded.effort_mismatch_json)
      assert Jason.decode!(reloaded.effort_mismatch_json)["reason"] == "effort_not_advertised"
    end

    @tag :wal_db
    test "2 concurrent complex subplans racing for 1 Opus slot under real SQLite WAL" do
      with_wal_db(fn repo_pid ->
        %{run: run} = seed_run!(%{risk_category: "complex", opus_turn_allowance: 1})

        tasks =
          for idx <- 1..2 do
            Task.async(fn ->
              Repo.put_dynamic_repo(repo_pid)

              Budget.reserve_opus_turn(run.id, "subplan-race-#{idx}", "strategy",
                broadcast: false
              )
            end)
          end

        results = Task.await_many(tasks, 10_000)

        winners = Enum.filter(results, &match?({:ok, %BudgetReservation{}}, &1))
        losers = Enum.filter(results, &match?({:error, :opus_allowance_exhausted}, &1))

        assert length(winners) == 1
        assert length(losers) == 1

        [{:ok, winner_res}] = winners

        # Retrying with the winner's same decision_id returns idempotent existing reservation
        assert {:ok, :idempotent_existing, existing} =
                 Budget.reserve_opus_turn(run.id, winner_res.decision_id, "strategy",
                   broadcast: false
                 )

        assert existing.id == winner_res.id

        reloaded = Repo.get!(Run, run.id)
        assert reloaded.opus_turns_reserved == 1
        assert reloaded.opus_turns_spent == 0
      end)
    end

    test "Complex -> Critical preserves 1 turn strictly for final review and expires review on candidate change" do
      %{run: run, rev: rev} = seed_run!(%{risk_category: "complex", opus_turn_allowance: 1})

      # Spend the 1 Complex strategy turn
      {:ok, res1} = Budget.reserve_opus_turn(run.id, "dec-complex-1", "strategy")
      {:ok, _} = Budget.mark_turn_dispatched(res1.id)

      {:ok, _} =
        Budget.complete_opus_turn(res1.id, %{
          usage: %UsageReport{
            model: "opus_5_5",
            effort: "low",
            reported_credits_micros: 150_000,
            provider_usage_id: "usage-1",
            metering_status: :reported
          }
        })

      # Reclassify Complex -> Critical: allowance becomes 2, spent stays 1 (NEVER reset!)
      {:ok, crit_run} = Budget.reclassify_risk(run.id, "critical", reason: "Touches ALB routing")
      assert crit_run.risk_category == "critical"
      assert crit_run.opus_turn_allowance == 2
      assert crit_run.opus_turns_spent == 1
      assert crit_run.opus_final_review_required == true

      # Strategy / escalation turn MUST be blocked by Critical final-review preservation
      assert {:error, :reserved_for_final_review} =
               Budget.reserve_opus_turn(run.id, "dec-strat-blocked", "strategy")

      assert {:error, :reserved_for_final_review} =
               Budget.reserve_opus_turn(run.id, "dec-esc-blocked", "escalation")

      # Final review turn IS allowed and binds exact candidate_commit_sha
      {:ok, rev_res} =
        Budget.reserve_opus_turn(run.id, "dec-final-rev", "final_review",
          candidate_commit_sha: @cand_sha_1
        )

      {:ok, _} = Budget.mark_turn_dispatched(rev_res.id)

      {:ok, _} =
        Budget.complete_opus_turn(rev_res.id, %{
          approved: true,
          candidate_commit_sha: @cand_sha_1,
          usage: %UsageReport{
            model: "opus_5_5",
            effort: "low",
            reported_credits_micros: 180_000,
            provider_usage_id: "usage-2",
            metering_status: :reported
          }
        })

      assert Repo.get!(Run, run.id).opus_final_review_candidate_sha == @cand_sha_1

      # Seed candidate verification evidence, preserved evidence, and baseline reproducer
      ev_old =
        seed_evidence!(run, rev, %{commit_sha: @cand_sha_1, evidence_kind: "verification_check"})

      ev_preserved =
        seed_evidence!(run, rev, %{commit_sha: @cand_sha_1, evidence_kind: "diff_measurement"})

      ev_repro =
        seed_evidence!(run, rev, %{commit_sha: @base_sha, evidence_kind: "reproduction_failure"})

      # Advance candidate commit -> invalidates old evidence, expires review, creates human_critical_review decision
      {:ok, drift} =
        Budget.on_candidate_commit_changed(run.id, @cand_sha_2,
          preserve_evidence_ids: [ev_preserved.id]
        )

      assert drift.run.candidate_commit_sha == @cand_sha_2
      assert drift.run.opus_final_review_candidate_sha == nil
      assert drift.run.human_critical_review_candidate_sha == nil
      assert drift.expired_reviews_count == 1
      assert drift.invalidated_evidence_count == 1

      assert %PendingDecision{decision_kind: "human_critical_review", status: "pending"} =
               drift.human_review_decision

      assert Repo.get!(BudgetReservation, rev_res.id).status == "expired_candidate_changed"

      assert Repo.get!(EvidenceItem, ev_old.id).applicability_status ==
               "invalidated_commit_changed"

      assert Repo.get!(EvidenceItem, ev_preserved.id).applicability_status == "valid"
      assert Repo.get!(EvidenceItem, ev_repro.id).applicability_status == "valid"

      # Spent turns were NOT refunded (0 turns remain)
      assert {:error, :opus_allowance_exhausted} =
               Budget.reserve_opus_turn(run.id, "dec-after-expiry", "final_review")
    end

    test "on_pr_head_changed updates head_commit_sha on read-only PR review and sweeps stale evidence" do
      %{run: pr_run, rev: rev} =
        seed_run!(%{
          mode: "pr_review",
          read_only_mode: true,
          candidate_commit_sha: nil,
          head_commit_sha: @head_sha,
          risk_category: "critical",
          opus_turn_allowance: 2
        })

      ev =
        seed_evidence!(pr_run, rev, %{commit_sha: @head_sha, evidence_kind: "reviewer_verdict"})

      new_head = String.duplicate("f", 40)

      {:ok, res} = Budget.on_pr_head_changed(pr_run.id, new_head)
      assert res.run.head_commit_sha == new_head
      assert res.run.candidate_commit_sha == nil
      assert res.invalidated_evidence_count == 1
      assert Repo.get!(EvidenceItem, ev.id).applicability_status == "invalidated_commit_changed"

      events = Repo.all(from e in RunEvent, where: e.run_id == ^pr_run.id, select: e.event_type)
      assert "pr_head_changed" in events
    end

    test "uncertain Opus delivery blocks new turns until reconcile_uncertain_turn marks spent with delayed hold" do
      %{run: run} = seed_run!(%{risk_category: "critical", opus_turn_allowance: 2})

      {:ok, res} = Budget.reserve_opus_turn(run.id, "dec-uncertain-1", "strategy")
      {:ok, _} = Budget.mark_turn_dispatched(res.id)
      {:ok, uncertain} = Budget.mark_turn_uncertain(res.id, reason: :transport_dropped)
      assert uncertain.status == "uncertain_reconciling"

      # Reconciliation barrier blocks subsequent reservations
      assert {:error, :reconciliation_required} =
               Budget.reserve_opus_turn(run.id, "dec-blocked-by-barrier", "final_review")

      # Reconcile without usage -> fail-safe 'spent' (never refunded), keeps delayed_pending hold
      {:ok, reconciled} = Budget.reconcile_uncertain_turn(res.id)
      assert reconciled.status == "spent"
      assert not is_nil(reconciled.reconciled_at)
      assert not is_nil(reconciled.completed_at)

      reloaded = Repo.get!(Run, run.id)
      assert reloaded.opus_turns_spent == 1
      assert reloaded.metering_delayed == true
      assert reloaded.credits_estimated_outstanding_micros == 200_000

      hold =
        Repo.one!(
          from c in CreditLedgerEntry,
            where: c.budget_reservation_id == ^res.id and c.entry_kind == "estimate_hold"
        )

      assert hold.metering_state == "delayed_pending"

      # Barrier is cleared; remaining 1 turn is reserved strictly for final_review
      assert {:ok, final_res} =
               Budget.reserve_opus_turn(run.id, "dec-after-reconcile", "final_review")

      assert final_res.status == "reserved"
    end

    test "delayed metering stops paid dispatches at credit_stop_threshold_bps and deduplicates provider_usage_id" do
      %{run: run} =
        seed_run!(%{
          risk_category: "complex",
          opus_turn_allowance: 1,
          credit_limit_micros: 1_000_000,
          credit_stop_threshold_bps: 9000
        })

      # Hold 800_000 with delayed_pending -> stop_cap = 900_000; 800_000 + 200_000 > 900_000
      {:ok, _} =
        Budget.record_credit_estimate_hold(run.id, %{
          model_id: "haiku_max",
          effort_level: "max",
          credits_micros: 800_000,
          metering_state: "delayed_pending"
        })

      assert {:error, :credit_threshold_reached} =
               Budget.reserve_opus_turn(run.id, "dec-threshold-stop", "strategy",
                 est_opus_micros: 200_000
               )

      events = Repo.all(from e in RunEvent, where: e.run_id == ^run.id, select: e.event_type)
      assert "paid_dispatch_stopped_credit_threshold" in events

      # Settling usage deduplicates by provider_usage_id
      {:ok, entry1} =
        Budget.settle_reported_credits(run.id, %{
          model_id: "haiku_max",
          effort_level: "max",
          reported_credits_micros: 120_000,
          release_estimate_micros: 800_000,
          provider_usage_id: "prov-usage-xyz"
        })

      {:ok, :idempotent_existing, entry2} =
        Budget.settle_reported_credits(run.id, %{
          model_id: "haiku_max",
          effort_level: "max",
          reported_credits_micros: 120_000,
          provider_usage_id: "prov-usage-xyz"
        })

      assert entry1.id == entry2.id
      assert Repo.get!(Run, run.id).credits_reported_total_micros == 120_000
    end

    test "server-authorized increase_opus_budget and record_human_critical_review enforce auth, dedup & exact SHA" do
      %{run: run} = seed_run!(%{risk_category: "critical", opus_turn_allowance: 2})
      operator = authorized_operator()

      # Unauthorized actor rejected
      assert_raise Auth.UnauthorizedError, fn ->
        Budget.increase_opus_budget(run.id, %{delta: 1, request_id: "req-unauth"}, nil)
      end

      # Idempotent request_id dedup
      {:ok, run1} =
        Budget.increase_opus_budget(run.id, %{delta: 1, request_id: "req-inc-1"}, operator)

      assert run1.opus_turn_allowance == 3

      {:ok, run2} =
        Budget.increase_opus_budget(run.id, %{delta: 1, request_id: "req-inc-1"}, operator)

      assert run2.opus_turn_allowance == 3

      # Parameter tampering under reused request_id rejected
      assert {:error, :request_id_conflict} =
               Budget.increase_opus_budget(run.id, %{delta: 5, request_id: "req-inc-1"}, operator)

      # Human critical review rejects mismatched SHA, succeeds for exact active candidate SHA
      assert {:error, {:candidate_commit_mismatch, _}} =
               Budget.record_human_critical_review(
                 run.id,
                 %{candidate_commit_sha: @cand_sha_2, request_id: "req-hcr-bad"},
                 operator
               )

      {:ok, reviewed} =
        Budget.record_human_critical_review(
          run.id,
          %{candidate_commit_sha: @cand_sha_1, request_id: "req-hcr-ok"},
          operator
        )

      assert reviewed.human_critical_review_candidate_sha == @cand_sha_1
    end

    test "settle_reservation_usage clears metering_delayed, human critical review satisfies reserve guard, increase_opus_budget closes decisions, and release_attempt_estimate_holds clears holds" do
      %{run: run, rev: rev} =
        seed_run!(%{
          risk_category: "critical",
          opus_turn_allowance: 2,
          candidate_commit_sha: @cand_sha_1
        })

      operator = authorized_operator()

      # 1. Delayed Opus turn sets metering_delayed = true; settling via reconcile_uncertain_turn clears it!
      {:ok, res1} = Budget.reserve_opus_turn(run.id, "dec-delay-1", "strategy")
      {:ok, _} = Budget.mark_turn_dispatched(res1.id)
      {:ok, _} = Budget.mark_turn_uncertain(res1.id)

      # Set metering_delayed = true on hold & run
      {:ok, _} =
        Budget.settle_reported_credits(run.id, %{
          budget_reservation_id: res1.id,
          metering_delayed: true
        })

      assert Repo.get!(Run, run.id).metering_delayed == true

      # Now reconcile with actual reported credits -> must clear metering_delayed!
      {:ok, _} =
        Budget.reconcile_uncertain_turn(res1.id,
          usage: %UsageReport{
            model: "opus_5_5",
            effort: "low",
            reported_credits_micros: 140_000,
            provider_usage_id: "usage-clear-delay-1",
            metering_status: :reported
          }
        )

      reloaded_after_settle = Repo.get!(Run, run.id)
      assert reloaded_after_settle.metering_delayed == false
      assert reloaded_after_settle.credits_estimated_outstanding_micros == 0
      assert reloaded_after_settle.credits_reported_total_micros == 140_000

      # 2. With 1 remaining Opus turn on Critical run, strategy is blocked until human_critical_review is recorded
      assert {:error, :reserved_for_final_review} =
               Budget.reserve_opus_turn(run.id, "dec-blocked-before-human", "strategy")

      {:ok, _} =
        Budget.record_human_critical_review(
          run.id,
          %{candidate_commit_sha: @cand_sha_1, request_id: "hcr-unlock-1"},
          operator
        )

      # Now human_critical_review_candidate_sha == active_sha -> remaining Opus turn IS usable for strategy!
      assert {:ok, res2} = Budget.reserve_opus_turn(run.id, "dec-allowed-after-human", "strategy")
      assert res2.status == "reserved"

      # 3. increase_opus_budget closes pending budget_increase decisions and broadcasts :approvals_updated
      now = Validations.utc_now_usec()

      budget_dec =
        %PendingDecision{}
        |> PendingDecision.changeset(%{
          run_id: run.id,
          decision_kind: "budget_increase",
          policy_outcome: "approval_needed",
          policy_version: 1,
          base_commit_sha: @base_sha,
          candidate_commit_sha: @cand_sha_1,
          inputs_digest: @inputs_digest,
          request_binding_digest: Validations.sha256_hex("budget-inc-dec"),
          action_type: "budget_increase",
          resource_canonical: %{"delta" => 1},
          exact_operation: "Increase Opus budget by +1",
          what_leaves_machine: "None",
          what_test_receives: "None",
          agent_rationale: "Need +1 turn",
          status: "pending",
          expires_at: DateTime.add(now, 600, :second)
        })
        |> Repo.insert!()

      :ok = Phoenix.PubSub.subscribe(Beam.PubSub, Events.approvals_topic())

      {:ok, bumped_run} =
        Budget.increase_opus_budget(run.id, %{delta: 1, request_id: "inc-close-dec-1"}, operator)

      assert bumped_run.opus_turn_allowance == 3
      assert Repo.get!(PendingDecision, budget_dec.id).status == "approved_consumed"

      dec_id = budget_dec.id

      assert_receive {:approvals_updated, %{event_type: "decision_approved", entity_id: ^dec_id}},
                     1_000

      # 4. release_attempt_estimate_holds/3 cleanly releases unsettled holds inside a tx
      task =
        %OrchTask{}
        |> OrchTask.changeset(%{
          run_id: run.id,
          plan_revision_id: rev.id,
          logical_key: "hold-release-t",
          kind: "investigate",
          objective: "Hold release test",
          expected_deliverable: "D",
          worker_profile: "haiku_read_only",
          requires_worktree: false,
          write_paths_json: "[]",
          query_fingerprint: Validations.sha256_hex("hold-release-t"),
          status: "claimed"
        })
        |> Repo.insert!()

      att =
        %TaskAttempt{}
        |> TaskAttempt.changeset(%{
          run_id: run.id,
          task_id: task.id,
          attempt_number: 1,
          plan_revision: 1,
          worker_node: "test@local",
          base_commit_sha: @base_sha,
          process_status: "running",
          outcome_status: "in_progress",
          estimated_credits_micros: 15_000
        })
        |> Repo.insert!()

      {:ok, _} =
        Budget.record_credit_estimate_hold(run.id, %{
          task_id: task.id,
          attempt_id: att.id,
          model_id: "haiku_5_5",
          effort_level: "default",
          credits_micros: 15_000,
          metering_state: "delayed_pending"
        })

      before_outstanding = Repo.get!(Run, run.id).credits_estimated_outstanding_micros
      assert Repo.get!(Run, run.id).metering_delayed == true

      assert {:ok, 15_000} = Budget.release_attempt_estimate_holds(Repo, run.id, att.id)
      after_run = Repo.get!(Run, run.id)
      assert after_run.credits_estimated_outstanding_micros == before_outstanding - 15_000
      assert after_run.metering_delayed == false
      # Idempotent second call releases 0
      assert {:ok, 0} = Budget.release_attempt_estimate_holds(Repo, run.id, att.id)
    end

    @tag :wal_db
    test "Opus turn and credit counters survive full repo restart against persistent SQLite WAL file" do
      tmp_dir =
        Path.join(
          System.tmp_dir!(),
          "beam_budget_restart_#{System.unique_integer([:positive, :monotonic])}"
        )

      File.mkdir_p!(tmp_dir)
      db_path = Path.join(tmp_dir, "restart.db")
      # Establish WAL before the four connections race to change the journal mode.
      {:ok, db} = Exqlite.Sqlite3.open(db_path)
      :ok = Exqlite.Sqlite3.execute(db, "PRAGMA journal_mode = wal;")
      :ok = Exqlite.Sqlite3.close(db)

      on_exit(fn -> File.rm_rf(tmp_dir) end)

      repo_opts = [
        name: nil,
        database: db_path,
        pool: DBConnection.ConnectionPool,
        pool_size: 4,
        journal_mode: :wal,
        foreign_keys: :on,
        busy_timeout: 5_000,
        default_transaction_mode: :immediate,
        log: false
      ]

      prev = Repo.get_dynamic_repo()

      try do
        {:ok, pid1} = Repo.start_link(repo_opts)
        Repo.put_dynamic_repo(pid1)

        migrations_path = Application.app_dir(:beam, "priv/repo/migrations")
        migrations = load_cached_migrations(migrations_path)
        Ecto.Migrator.run(Repo, migrations, :up, all: true, dynamic_repo: pid1, log: false)

        %{run: run} = seed_run!(%{risk_category: "critical", opus_turn_allowance: 2})

        {:ok, res} =
          Budget.reserve_opus_turn(run.id, "dec-survive-1", "strategy", broadcast: false)

        {:ok, _} = Budget.mark_turn_dispatched(res.id, broadcast: false)

        {:ok, _} =
          Budget.complete_opus_turn(
            res.id,
            %{
              usage: %UsageReport{
                model: "opus_5_5",
                effort: "low",
                reported_credits_micros: 210_000,
                provider_usage_id: "usage-survive-1",
                metering_status: :reported
              }
            },
            broadcast: false
          )

        Supervisor.stop(pid1, :normal, 5_000)

        # Simulated boot: fresh Repo pool reading the same SQLite database file
        {:ok, pid2} = Repo.start_link(repo_opts)
        Repo.put_dynamic_repo(pid2)

        {:ok, summary} = Budget.summary(run.id)
        assert summary.opus_turn_allowance == 2
        assert summary.opus_turns_spent == 1
        assert summary.opus_turns_reserved == 0
        assert summary.opus_turns_remaining == 1
        assert summary.credits_reported_total_micros == 210_000

        # Critical final review invariant survives restart
        assert {:error, :reserved_for_final_review} =
                 Budget.reserve_opus_turn(run.id, "dec-post-restart", "strategy",
                   broadcast: false
                 )

        Supervisor.stop(pid2, :normal, 5_000)
      after
        Repo.put_dynamic_repo(prev)
      end
    end
  end

  defp load_cached_migrations(migrations_path) do
    cache_key = {Beam.DataCase, :migrations, migrations_path}

    case :persistent_term.get(cache_key, :not_cached) do
      migrations when is_list(migrations) ->
        migrations

      :not_cached ->
        prev_ignore = Code.get_compiler_option(:ignore_module_conflict)
        Code.put_compiler_option(:ignore_module_conflict, true)

        try do
          migrations =
            migrations_path
            |> Path.join("*.exs")
            |> Path.wildcard()
            |> Enum.sort()
            |> Enum.flat_map(fn file ->
              case Integer.parse(Path.rootname(Path.basename(file))) do
                {version, "_" <> _name} ->
                  case Enum.find(Code.compile_file(file), fn {mod, _bin} ->
                         function_exported?(mod, :__migration__, 0)
                       end) do
                    {mod, _bin} -> [{version, mod}]
                    nil -> []
                  end

                _ ->
                  []
              end
            end)

          :persistent_term.put(cache_key, migrations)
          migrations
        after
          Code.put_compiler_option(:ignore_module_conflict, prev_ignore)
        end
    end
  end
end
