defmodule Beam.RecoveryAndPublishingTest do
  use Beam.DataCase, async: false

  alias Beam.{Approvals, Auth, Budget, Events, Publishing, RecoveryBoot, Redactor, Scheduler}
  alias Beam.Auth.LocalSession
  alias Beam.Git.{FakeProvider, Integrator, Mirror, Publisher, Safety, Worktree}
  alias Beam.Recovery.Reconciler
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Runners.FakeRunner

  alias Beam.Schemas.{
    ArtifactRecord,
    BudgetReservation,
    EvidenceItem,
    ExternalAction,
    PendingDecision,
    PlanRevision,
    Project,
    ResourceLock,
    Run,
    RunEvent,
    Task,
    TaskAttempt,
    TaskWriteReservation,
    Validations
  }

  alias Beam.TestSupport.GitFixture

  @env_digest String.duplicate("e", 64)

  setup do
    {:ok, _} = LocalSession.ensure_initialized()
    token = LocalSession.read_operator_token()
    {:ok, operator} = Auth.authenticate_token(token)

    FakeRunner.reset()
    {:ok, provider} = FakeProvider.start_link(name: nil, start_pr_number: 42)
    {:ok, integrator} = Integrator.start_link(name: nil)

    fixture = GitFixture.create_bug_fixture()

    tmp_root =
      Path.join(
        System.tmp_dir!(),
        "beam_m8_#{System.unique_integer([:positive, :monotonic])}"
      )

    mirror_path = Path.join(tmp_root, "mirror.git")
    state_dir = Path.join(tmp_root, "state")
    File.mkdir_p!(state_dir)

    {:ok, ^mirror_path} = Mirror.ensure_mirror(fixture.bare_path, mirror_path)

    on_exit(fn ->
      FakeRunner.reset()
      if Process.alive?(provider), do: GenServer.stop(provider, :normal, 5_000)
      if Process.alive?(integrator), do: GenServer.stop(integrator, :normal, 5_000)
      GitFixture.cleanup(fixture)
      File.rm_rf(tmp_root)
    end)

    {:ok,
     operator: operator,
     provider: provider,
     integrator: integrator,
     fixture: fixture,
     mirror_path: mirror_path,
     state_dir: state_dir}
  end

  defp seed_run_bundle(fixture, mirror_path, opts \\ []) do
    repo = Keyword.get(opts, :repo, Repo)
    now = Validations.utc_now_usec()
    unique = System.unique_integer([:positive, :monotonic])
    pr_prod = Keyword.get(opts, :pr_automation_reaches_prod, "no")
    read_only? = Keyword.get(opts, :read_only_mode, false)
    mode = if read_only?, do: "pr_review", else: Keyword.get(opts, :mode, "bug_fix")
    candidate_sha = Keyword.get(opts, :candidate_commit_sha)

    named_checks = [
      %{
        "name" => "pricing_check",
        "command" => ["elixir", "test/reproducer.exs"],
        "runner_profile" => "ex_sandbox_bwrap_offline",
        "preapproved_offline" => true
      }
    ]

    project =
      %Project{}
      |> Project.changeset(%{
        id: Validations.uuid7(),
        name: "m8-proj-#{unique}",
        repo_url: fixture.bare_path,
        local_mirror_path: mirror_path,
        default_branch: fixture.default_branch,
        named_checks_json: named_checks,
        pr_automation_reaches_prod: pr_prod,
        safe_publish_branch_prefix: "beam/"
      })
      |> repo.insert!()

    run_id = Validations.uuid7()

    run_branch =
      if read_only? do
        nil
      else
        {:ok, ref} = Mirror.init_run_branch(mirror_path, run_id, fixture.base_sha)
        ref
      end

    run =
      %Run{}
      |> Run.changeset(%{
        id: run_id,
        project_id: project.id,
        mode: mode,
        goal: "Recover & publish verified pricing fix",
        read_only_mode: read_only?,
        base_commit_sha: fixture.base_sha,
        head_commit_sha: fixture.base_sha,
        candidate_commit_sha: candidate_sha,
        run_branch: run_branch,
        environment_digest: @env_digest,
        status: "running",
        risk_category: Keyword.get(opts, :risk_category, "routine"),
        opus_turn_allowance: Keyword.get(opts, :opus_turn_allowance, 0),
        opus_final_review_required: Keyword.get(opts, :opus_final_review_required, false),
        opus_final_review_candidate_sha: Keyword.get(opts, :opus_final_review_candidate_sha),
        credit_limit_micros: 5_000_000,
        time_limit_sec: 3600,
        deadline_at: DateTime.add(now, 3600, :second),
        policy_version_snapshot: project.policy_version
      })
      |> repo.insert!()

    rev =
      %PlanRevision{}
      |> PlanRevision.changeset(%{
        id: Validations.uuid7(),
        run_id: run.id,
        revision_number: 1,
        based_on_revision: 0,
        kind: "initial",
        planner_model: "haiku_5_5",
        planner_effort: "default",
        reason: "M8 plan",
        proposal_json: %{"based_on_revision" => 0},
        status: "accepted",
        created_at: now
      })
      |> repo.insert!()

    %{project: project, run: run, rev: rev, run_branch: run_branch}
  end

  defp insert_verified_candidate_evidence!(repo, project, run, rev, candidate_sha, opts \\ []) do
    now = Validations.utc_now_usec()
    unique = System.unique_integer([:positive, :monotonic])
    applicability = Keyword.get(opts, :applicability_status, "valid")
    passed? = Keyword.get(opts, :assertions_passed, true)

    verify_task =
      %Task{}
      |> Task.changeset(%{
        id: Validations.uuid7(),
        run_id: run.id,
        plan_revision_id: rev.id,
        logical_key: "verify_#{unique}",
        kind: "verify",
        objective: "Verify pricing check",
        expected_deliverable: "Passing check",
        worker_profile: "deterministic_sandbox",
        requires_worktree: false,
        write_paths_json: [],
        input_refs_json: [],
        query_fingerprint: Validations.sha256_hex("m8_ver_#{unique}"),
        check_name: "pricing_check",
        status: "completed",
        finding_status: "accepted_confirmed"
      })
      |> repo.insert!()

    attempt =
      %TaskAttempt{}
      |> TaskAttempt.changeset(%{
        id: Validations.uuid7(),
        run_id: run.id,
        task_id: verify_task.id,
        attempt_number: 1,
        plan_revision: 1,
        worker_node: "test:1",
        base_commit_sha: candidate_sha,
        result_commit_sha: candidate_sha,
        process_status: "exited_ok",
        outcome_status: "completed_valid",
        started_at: now,
        heartbeat_at: now,
        finished_at: now
      })
      |> repo.insert!()

    [check_def] = Jason.decode!(project.named_checks_json)
    inputs_digest = Policy.compute_inputs_digest([])
    check_digest = Policy.compute_check_digest(check_def)

    composite =
      Policy.compute_composite_binding_digest(%{
        commit_sha: candidate_sha,
        inputs_digest: inputs_digest,
        check_digest: check_digest,
        frozen_reproducer_digest: run.frozen_reproducer_digest,
        environment_digest: run.environment_digest,
        policy_version: project.policy_version
      })

    %EvidenceItem{}
    |> EvidenceItem.changeset(%{
      id: Validations.uuid7(),
      run_id: run.id,
      task_id: verify_task.id,
      attempt_id: attempt.id,
      evidence_kind: "verification_check",
      certainty: "confirmed",
      summary_redacted: "pricing_check passed on #{String.slice(candidate_sha, 0, 7)}",
      structured_payload_json:
        Jason.encode!(%{"check_name" => "pricing_check", "passed" => passed?}),
      source_ref: "check:pricing_check",
      observed_at: now,
      scope_description: "Candidate verification",
      commit_sha: candidate_sha,
      inputs_digest: inputs_digest,
      check_digest: check_digest,
      frozen_reproducer_digest: run.frozen_reproducer_digest,
      environment_digest: run.environment_digest,
      policy_version: project.policy_version,
      composite_binding_digest: composite,
      assertions_passed: passed?,
      applicability_status: applicability
    })
    |> repo.insert!()
  end

  describe "mid-edit Process.exit(pid, :kill) crash recovery & clean fresh-worktree retry" do
    test "reconciles dirty locked worktree with redacted diff artifact and retries cleanly in a fresh worktree",
         %{
           integrator: integrator,
           fixture: fixture,
           mirror_path: mirror_path,
           state_dir: state_dir
         } do
      %{run: run, rev: rev, run_branch: run_branch} = seed_run_bundle(fixture, mirror_path)

      edit_task =
        %Task{}
        |> Task.changeset(%{
          id: Validations.uuid7(),
          run_id: run.id,
          plan_revision_id: rev.id,
          logical_key: "crash_edit_task",
          kind: "edit",
          objective: "Fix pricing bug",
          expected_deliverable: "Updated lib/pricing.ex",
          worker_profile: "haiku_edit",
          requires_worktree: true,
          write_paths_json: ["lib/pricing.ex"],
          input_refs_json: [],
          query_fingerprint: Validations.sha256_hex("crash_edit_fp"),
          status: "ready",
          max_attempts: 3
        })
        |> Repo.insert!()

      %TaskWriteReservation{}
      |> TaskWriteReservation.changeset(%{
        id: Validations.uuid7(),
        run_id: run.id,
        task_id: edit_task.id,
        path_norm: "lib/pricing.ex",
        is_active: false
      })
      |> Repo.insert!()

      {:ok, %{attempt: attempt_1}} = Scheduler.claim_next_task(run.id)
      assert attempt_1.attempt_number == 1

      leaked_secret = "m8_mid_edit_secret_token_99887766"
      Redactor.register_secret(leaked_secret)

      parent = self()

      # Spawn simulated worker registering under Beam.RunRegistry and writing dirty files + stale index.lock
      {worker_pid, worker_ref} =
        spawn_monitor(fn ->
          {:ok, _} = Registry.register(Beam.RunRegistry, {:worker, attempt_1.id}, :active)

          {:ok, wt} =
            Worktree.create(mirror_path,
              task_kind: :edit,
              read_only_mode: false,
              base_commit_sha: fixture.base_sha,
              reserved_paths: ["lib/pricing.ex"],
              run_id: run.id,
              attempt_id: attempt_1.id,
              state_dir: state_dir
            )

          # Write half-baked dirty edit containing a secret + simulate stale .git/index.lock
          File.write!(
            Path.join(wt.worktree_path, "lib/pricing.ex"),
            "# partial edit with secret #{leaked_secret}\ndefmodule Broken do\n"
          )

          {:ok, "gitdir: " <> raw_gitdir} = File.read(Path.join(wt.worktree_path, ".git"))
          gitdir = String.trim(raw_gitdir)
          File.write!(Path.join(gitdir, "index.lock"), "stale lock")

          send(parent, {:worktree_dirty, wt.worktree_path})
          Process.sleep(:infinity)
        end)

      assert_receive {:worktree_dirty, dirty_wt_path}, 5_000
      assert File.dir?(dirty_wt_path)

      Repo.query!(
        "UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2",
        [
          dirty_wt_path,
          attempt_1.id
        ]
      )

      # Hard kill worker mid-edit!
      Process.exit(worker_pid, :kill)
      assert_receive {:DOWN, ^worker_ref, :process, ^worker_pid, :killed}, 5_000

      # Before reconciliation, scheduler cannot claim a retry
      assert {:noop, :no_eligible_task} = Scheduler.claim_next_task(run.id)

      # Reconcile crashed attempt
      {:ok, recon_res} = Reconciler.reconcile_crashed_attempt(attempt_1.id)
      assert recon_res.outcome == :reconciled_discarded
      assert recon_res.had_index_lock == true
      assert "lib/pricing.ex" in recon_res.dirty_files
      refute File.exists?(dirty_wt_path)

      # Redacted dirty diff artifact stored cleanly without secret!
      artifact = Repo.get!(ArtifactRecord, recon_res.artifact.id)
      assert artifact.artifact_kind == "diff_patch"
      assert artifact.redaction_status == "redacted"
      stored_diff = File.read!(artifact.storage_path)
      assert stored_diff =~ "pricing.ex"
      assert stored_diff =~ "[REDACTED]"
      refute stored_diff =~ leaked_secret

      # Attempt marked failed + reconciled_discarded; reservations & active_attempt_id cleared; task ready for retry!
      reloaded_a1 = Repo.get!(TaskAttempt, attempt_1.id)
      assert reloaded_a1.outcome_status == "failed"
      assert reloaded_a1.reconciliation_status == "reconciled_discarded"

      reloaded_task = Repo.get!(Task, edit_task.id)
      assert reloaded_task.status == "ready"
      assert is_nil(reloaded_task.active_attempt_id)

      assert 0 ==
               TaskWriteReservation
               |> where([r], r.task_id == ^edit_task.id and r.is_active == true)
               |> Repo.aggregate(:count)

      # Retry cleanly in a fresh worktree!
      {:ok, %{attempt: attempt_2}} = Scheduler.claim_next_task(run.id)
      assert attempt_2.attempt_number == 2

      {:ok, wt2} =
        Worktree.create(mirror_path,
          task_kind: :edit,
          read_only_mode: false,
          base_commit_sha: fixture.base_sha,
          reserved_paths: ["lib/pricing.ex"],
          run_id: run.id,
          attempt_id: attempt_2.id,
          state_dir: state_dir
        )

      assert wt2.worktree_path != dirty_wt_path
      refute File.read!(Path.join(wt2.worktree_path, "lib/pricing.ex")) =~ "partial edit"

      Repo.query!(
        "UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2",
        [
          wt2.worktree_path,
          attempt_2.id
        ]
      )

      File.write!(
        Path.join(wt2.worktree_path, "lib/pricing.ex"),
        "defmodule FixturePricing do\n  def apply_discount(cents, pct), do: cents - div(cents * pct, 100)\nend\n"
      )

      FakeRunner.set_default_outcome(%{
        status: :passed,
        exit_code: 0,
        stdout: "PASS\n",
        stderr: ""
      })

      {:ok, int_res} = Integrator.integrate_attempt(attempt_2.id, server: integrator)
      assert int_res.run_branch == run_branch
      assert Repo.get!(Task, edit_task.id).status == "completed"
      refute File.exists?(wt2.worktree_path)
    end
  end

  describe "crash-after-FakeProvider-PR-accept restart recovery (zero duplicate PRs)" do
    @tag :wal_db
    test "recovers exact PR #42 after crash before SQLite commit with create_pr_count == 1 and refreshes active_run_slot",
         %{operator: operator, provider: provider, fixture: fixture, mirror_path: mirror_path} do
      with_wal_db(fn repo_pid ->
        candidate_sha = fixture.base_sha

        %{project: project, run: run, rev: rev} =
          seed_run_bundle(fixture, mirror_path,
            pr_automation_reaches_prod: "no",
            candidate_commit_sha: candidate_sha
          )

        _ev = insert_verified_candidate_evidence!(Repo, project, run, rev, candidate_sha)

        # Simulate active_run_slot held by prior boot and an uncertain Opus turn awaiting recovery
        Repo.query!(
          """
          UPDATE resource_locks
          SET owner_run_id = ?1, owner_token = 'old_boot:1', acquired_at = ?2
          WHERE lock_name = 'active_run_slot'
          """,
          [run.id, Validations.iso8601_usec(Validations.utc_now_usec())]
        )

        # Inject crash right after FakeProvider accepts PR #42, BEFORE SQLite commit!
        FakeProvider.inject_fault(:crash_after_pr_accept, server: provider)

        {pid, ref} =
          spawn_monitor(fn ->
            Repo.put_dynamic_repo(repo_pid)

            Publishing.publish_draft_pr(
              operator,
              run.id,
              %{
                request_id: "pub-crash-42",
                target_branch: "beam/pricing-fix-42"
              },
              provider_server: provider
            )
          end)

        assert_receive {:DOWN, ^ref, :process, ^pid, {:crash_after_pr_accept, 42}}, 5_000

        # Provider created PR #42 once, while SQLite still holds in_flight (uncommitted confirmation)
        assert FakeProvider.create_pr_count(provider) == 1
        assert FakeProvider.push_count(provider) == 1

        [ext_action] = ExternalAction |> where([ea], ea.run_id == ^run.id) |> Repo.all()
        assert ext_action.status == "in_flight"
        assert is_nil(ext_action.external_ref)

        # Simulate OTP restart running RecoveryBoot.run/1
        booted_tracker = self()

        {:ok, boot_res} =
          RecoveryBoot.run(
            boot_id: "new_boot:2",
            provider_server: provider,
            ensure_started_fn: fn rid, _opts ->
              send(booted_tracker, {:booted_run, rid})
              {:ok, self()}
            end,
            notify_recovery_fn: fn _rid, _opts -> :ok end
          )

        assert_receive {:booted_run, booted_run_id}
        assert booted_run_id == run.id

        # active_run_slot preserved & refreshed with new boot_id!
        lock = Repo.get!(ResourceLock, "active_run_slot")
        assert lock.owner_run_id == run.id
        assert lock.owner_token == "new_boot:2"

        # Exact PR #42 restored in SQLite with ZERO duplicate PR creation!
        assert FakeProvider.create_pr_count(provider) == 1
        assert FakeProvider.find_pr_count(provider) >= 2

        reconciled_action = Repo.get!(ExternalAction, ext_action.id)
        assert reconciled_action.status == "succeeded"
        assert reconciled_action.external_ref =~ "/pull/42"
        refute is_nil(reconciled_action.reconciled_at)

        decoded_params = Jason.decode!(reconciled_action.target_params_json)
        assert decoded_params["pr_number"] == 42
        assert decoded_params["pr_id"] == "pr_42"

        # Subsequent retry of publish_draft_pr returns restored PR #42 with create_pr_count STILL == 1!
        {:ok, second_res} =
          Publishing.publish_draft_pr(
            operator,
            run.id,
            %{request_id: "pub-retry-after-recovery", target_branch: "beam/pricing-fix-42"},
            provider_server: provider
          )

        assert second_res.pr.number == 42
        assert second_res.restored? == true
        assert FakeProvider.create_pr_count(provider) == 1
        assert boot_res.reconcile.boot_id == "new_boot:2"
      end)
    end

    test "Recovery.Reconciler reconciles uncertain_reconciling Opus turns fail-safely to spent",
         %{fixture: fixture, mirror_path: mirror_path} do
      %{run: run} =
        seed_run_bundle(fixture, mirror_path,
          risk_category: "complex",
          opus_turn_allowance: 1
        )

      {:ok, res} = Budget.reserve_opus_turn(run.id, "uncertain-strat", :strategy)
      {:ok, _} = Budget.mark_turn_dispatched(res.id)
      {:ok, _} = Budget.mark_turn_uncertain(res.id)

      assert {:error, :reconciliation_required} =
               Budget.reserve_opus_turn(run.id, "next-turn", :strategy)

      {:ok, summary} = Reconciler.reconcile_all()
      assert [{res_id, {:ok, reconciled_res}}] = summary.reconciled_turns
      assert res_id == res.id
      assert reconciled_res.status == "spent"
      refute is_nil(reconciled_res.reconciled_at)
      assert Repo.get!(BudgetReservation, res.id).status == "spent"
      assert Repo.get!(Run, run.id).opus_turns_spent == 1
    end
  end

  describe "production-reachability safety, read_only_mode, and expired-evidence publish gates" do
    test "pr_automation_reaches_prod = 'unknown' and 'yes' block remote push with push_count == 0 while local branch delivery succeeds",
         %{operator: operator, provider: provider, fixture: fixture, mirror_path: mirror_path} do
      candidate_sha = fixture.base_sha

      for {reachability, expected_blocker} <- [
            {"unknown", :production_reachability_uncertain},
            {"yes", :production_automation_reaches_prod}
          ] do
        %{project: project, run: run, rev: rev} =
          seed_run_bundle(fixture, mirror_path,
            pr_automation_reaches_prod: reachability,
            candidate_commit_sha: candidate_sha
          )

        _ev = insert_verified_candidate_evidence!(Repo, project, run, rev, candidate_sha)

        {:ok, gates} = Publishing.publish_gates(run.id)
        assert gates.checks_valid? == true
        assert gates.safety_allowed? == false
        assert gates.can_publish_draft_pr? == false
        assert gates.can_deliver_local_branch? == true

        assert {:error, {:local_branch_only, %Safety.Decision{blocker_code: ^expected_blocker}}} =
                 Publishing.publish_draft_pr(
                   operator,
                   run.id,
                   %{request_id: "blocked-push-#{reachability}"},
                   provider_server: provider
                 )

        assert FakeProvider.push_count(provider) == 0
        assert FakeProvider.create_pr_count(provider) == 0

        # Local branch delivery succeeds cleanly with zero remote push!
        {:ok, local_res} =
          Publishing.deliver_local_branch(operator, run.id, %{
            request_id: "local-deliver-#{reachability}",
            branch_slug: "fix-#{reachability}"
          })

        assert local_res.candidate_commit_sha == candidate_sha
        assert local_res.local_branch == "refs/heads/beam/fix-#{reachability}"
        assert {:ok, ^candidate_sha} = Mirror.pin_commit(mirror_path, local_res.local_branch)
        assert FakeProvider.push_count(provider) == 0
      end
    end

    test "read_only_mode = true and expired evidence refuse publish with push_count == 0",
         %{operator: operator, provider: provider, fixture: fixture, mirror_path: mirror_path} do
      candidate_sha = fixture.base_sha

      # 1. Read-only PR review run refuses both local delivery and draft PR
      %{run: ro_run} =
        seed_run_bundle(fixture, mirror_path,
          read_only_mode: true,
          pr_automation_reaches_prod: "no",
          candidate_commit_sha: candidate_sha
        )

      {:ok, ro_gates} = Publishing.publish_gates(ro_run.id)
      assert ro_gates.writable? == false
      assert ro_gates.can_deliver_local_branch? == false
      assert ro_gates.can_publish_draft_pr? == false

      assert {:error, :read_only_review_run} =
               Publishing.publish_draft_pr(operator, ro_run.id, %{request_id: "ro-pr"},
                 provider_server: provider
               )

      assert {:error, :read_only_review_run} =
               Publishing.deliver_local_branch(operator, ro_run.id, %{request_id: "ro-local"})

      assert FakeProvider.push_count(provider) == 0

      # 2. Expired/invalidated evidence refuses publish with push_count == 0
      %{project: proj2, run: exp_run, rev: rev2} =
        seed_run_bundle(fixture, mirror_path,
          pr_automation_reaches_prod: "no",
          candidate_commit_sha: candidate_sha
        )

      _inv_ev =
        insert_verified_candidate_evidence!(Repo, proj2, exp_run, rev2, candidate_sha,
          applicability_status: "invalidated_commit_changed"
        )

      {:ok, exp_gates} = Publishing.publish_gates(exp_run.id)
      assert exp_gates.checks_valid? == false
      assert exp_gates.can_publish_draft_pr? == false

      assert {:error, :verification_checks_not_valid} =
               Publishing.publish_draft_pr(operator, exp_run.id, %{request_id: "exp-ev-pr"},
                 provider_server: provider
               )

      assert FakeProvider.push_count(provider) == 0
    end

    test "publish_task_attempt executes claimed publish task idempotently after human git_publish_pr approval",
         %{operator: operator, provider: provider, fixture: fixture, mirror_path: mirror_path} do
      candidate_sha = fixture.base_sha

      %{project: project, run: run, rev: rev} =
        seed_run_bundle(fixture, mirror_path,
          pr_automation_reaches_prod: "no",
          candidate_commit_sha: candidate_sha
        )

      _ev = insert_verified_candidate_evidence!(Repo, project, run, rev, candidate_sha)

      pub_task =
        %Task{}
        |> Task.changeset(%{
          id: Validations.uuid7(),
          run_id: run.id,
          plan_revision_id: rev.id,
          logical_key: "publish_pr_task",
          kind: "publish",
          objective: "Publish verified fix as draft PR",
          expected_deliverable: "Confirmed draft PR URL",
          worker_profile: "deterministic_git",
          requires_worktree: false,
          write_paths_json: [],
          input_refs_json: [],
          permissions_json: %{"target_branch" => "beam/task-publish"},
          query_fingerprint: Validations.sha256_hex("pub_task_fp"),
          status: "awaiting_approval"
        })
        |> Repo.insert!()

      # Request and approve git_publish_pr decision bound to exact candidate SHA
      {:ok, pub_decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: pub_task.id,
          decision_kind: "git_publish_pr",
          resource: %{target_branch: "beam/task-publish"},
          agent_rationale: "Ready to open draft PR"
        })

      {:ok, _} =
        Approvals.decide(operator, pub_decision.id, :approve_once, %{
          request_id: "approve-pub-task",
          expected_binding_digest: pub_decision.request_binding_digest
        })

      assert Repo.get!(Task, pub_task.id).status == "ready"

      {:ok, %{attempt: pub_attempt}} = Scheduler.claim_next_task(run.id)
      assert pub_attempt.task_id == pub_task.id

      {:ok, pub_res} = Publishing.publish_task_attempt(pub_attempt.id, provider_server: provider)
      assert pub_res.pr.number == 42
      assert pub_res.pr.draft == true
      assert FakeProvider.push_count(provider) == 1
      assert FakeProvider.create_pr_count(provider) == 1
      assert Repo.get!(Task, pub_task.id).status == "completed"
      assert Repo.get!(TaskAttempt, pub_attempt.id).outcome_status == "completed_valid"
      assert is_nil(Repo.get!(ResourceLock, "git_integration_slot").owner_attempt_id)
    end
  end

  describe "Wave 1 regressions: Publishing races/bindings/gates & Reconciler phase ordering/cleanup" do
    @tag :wal_db
    test "concurrent publish_draft_pr rejects in_flight and uncertain_needs_reconcile with zero duplicate PRs",
         %{operator: operator, provider: provider, fixture: fixture, mirror_path: mirror_path} do
      with_wal_db(fn repo_pid ->
        candidate_sha = fixture.base_sha

        %{project: project, run: run, rev: rev} =
          seed_run_bundle(fixture, mirror_path,
            pr_automation_reaches_prod: "no",
            candidate_commit_sha: candidate_sha
          )

        _ev = insert_verified_candidate_evidence!(Repo, project, run, rev, candidate_sha)

        # 1. Explicit in_flight row MUST reject overlapping publish_draft_pr with :publish_in_flight
        branch_1 = "beam/race-inflight"

        idem_1 =
          Publisher.idempotency_key(
            run.id,
            candidate_sha,
            project.repo_url,
            project.default_branch,
            "draft_pr",
            branch_1
          )

        {:ok, dec1} =
          Approvals.create_request(%{
            run_id: run.id,
            decision_kind: "git_publish_pr",
            resource: %{
              repo: project.repo_url,
              target_branch: branch_1,
              base_branch: project.default_branch
            },
            agent_rationale: "Race guard test"
          })

        {:ok, _} =
          Approvals.decide(operator, dec1.id, :approve_once, %{
            request_id: "approve-race-guard-1",
            expected_binding_digest: dec1.request_binding_digest
          })

        ext_in_flight =
          %ExternalAction{}
          |> ExternalAction.changeset(%{
            id: Validations.uuid7(),
            run_id: run.id,
            pending_decision_id: dec1.id,
            action_kind: "git_create_pr",
            idempotency_key: idem_1,
            candidate_commit_sha: candidate_sha,
            target_params_json: %{
              "repo" => project.repo_url,
              "head_branch" => branch_1,
              "base_branch" => project.default_branch
            },
            status: "in_flight",
            dispatched_at: Validations.utc_now_usec()
          })
          |> Repo.insert!()

        assert {:error, :publish_in_flight} =
                 Publishing.publish_draft_pr(
                   operator,
                   run.id,
                   %{request_id: "concurrent-pub-1", target_branch: branch_1},
                   provider_server: provider
                 )

        assert FakeProvider.push_count(provider) == 0
        assert FakeProvider.create_pr_count(provider) == 0

        # 2. uncertain_needs_reconcile MUST reject with :publish_uncertain_needs_reconcile
        Repo.query!(
          "UPDATE external_actions SET status = 'uncertain_needs_reconcile' WHERE id = ?1",
          [ext_in_flight.id]
        )

        assert {:error, :publish_uncertain_needs_reconcile} =
                 Publishing.publish_draft_pr(
                   operator,
                   run.id,
                   %{request_id: "concurrent-pub-2", target_branch: branch_1},
                   provider_server: provider
                 )

        assert FakeProvider.create_pr_count(provider) == 0

        # 3. Clean aborted row allows concurrent 2-caller WAL race with at most 1 PR created!
        Repo.query!("UPDATE external_actions SET status = 'aborted' WHERE id = ?1", [
          ext_in_flight.id
        ])

        t1 =
          Elixir.Task.async(fn ->
            Repo.put_dynamic_repo(repo_pid)

            Publishing.publish_draft_pr(
              operator,
              run.id,
              %{request_id: "wal-race-1", target_branch: branch_1},
              provider_server: provider
            )
          end)

        t2 =
          Elixir.Task.async(fn ->
            Repo.put_dynamic_repo(repo_pid)

            Publishing.publish_draft_pr(
              operator,
              run.id,
              %{request_id: "wal-race-2", target_branch: branch_1},
              provider_server: provider
            )
          end)

        results = Elixir.Task.await_many([t1, t2], 15_000)
        assert FakeProvider.create_pr_count(provider) == 1
        assert FakeProvider.push_count(provider) == 1
        assert Enum.any?(results, &match?({:ok, %{pr: %{number: 42}}}, &1))

        Enum.each(results, fn res ->
          assert match?({:ok, %{pr: %{number: 42}}}, res) or res == {:error, :publish_in_flight}
        end)
      end)
    end

    test "Publishing rejects arbitrary target_repo and unbound/reused pending_decision_id while allowing configured companion repo",
         %{operator: operator, provider: provider, fixture: fixture, mirror_path: mirror_path} do
      candidate_sha = fixture.base_sha

      %{project: project, run: run, rev: rev} =
        seed_run_bundle(fixture, mirror_path,
          pr_automation_reaches_prod: "no",
          candidate_commit_sha: candidate_sha
        )

      companion_repo = "https://example.local/demo/companion.git"

      Repo.query!("UPDATE projects SET allowed_companion_repos_json = ?1 WHERE id = ?2", [
        Jason.encode!([companion_repo]),
        project.id
      ])

      _ev = insert_verified_candidate_evidence!(Repo, project, run, rev, candidate_sha)

      # 1. Arbitrary unauthorized target_repo is rejected with 0 pushes
      assert {:error, :unauthorized_target_repo} =
               Publishing.publish_draft_pr(
                 operator,
                 run.id,
                 %{
                   request_id: "evil-repo-pub",
                   target_repo: "https://attacker.example/evil/repo.git",
                   target_branch: "beam/evil-push"
                 },
                 provider_server: provider
               )

      assert FakeProvider.push_count(provider) == 0

      # 2. Decision bound to branch-a cannot be replayed onto branch-b or reused after consumption
      {:ok, dec_a} =
        Approvals.create_request(%{
          run_id: run.id,
          decision_kind: "git_publish_pr",
          resource: %{
            repo: companion_repo,
            target_branch: "beam/branch-a",
            base_branch: project.default_branch
          },
          agent_rationale: "Publish to companion branch-a"
        })

      {:ok, _} =
        Approvals.decide(operator, dec_a.id, :approve_once, %{
          request_id: "approve-branch-a",
          expected_binding_digest: dec_a.request_binding_digest
        })

      # Mismatched target_branch rejected
      assert {:error, :invalid_publish_decision} =
               Publishing.publish_draft_pr(
                 operator,
                 run.id,
                 %{
                   request_id: "mismatch-branch-b",
                   target_repo: companion_repo,
                   target_branch: "beam/branch-b",
                   pending_decision_id: dec_a.id
                 },
                 provider_server: provider
               )

      # Matching companion repo & branch succeeds
      assert {:ok, pub_res} =
               Publishing.publish_draft_pr(
                 operator,
                 run.id,
                 %{
                   request_id: "valid-companion-pub",
                   target_repo: companion_repo,
                   target_branch: "beam/branch-a",
                   pending_decision_id: dec_a.id
                 },
                 provider_server: provider
               )

      assert pub_res.pr.number == 42
      assert FakeProvider.create_pr_count(provider) == 1
      refute is_nil(Repo.get!(PendingDecision, dec_a.id).consumed_external_action_id)

      # Reusing already-consumed pending_decision_id for a different target_branch is rejected!
      assert {:error, :invalid_publish_decision} =
               Publishing.publish_draft_pr(
                 operator,
                 run.id,
                 %{
                   request_id: "reuse-consumed-dec",
                   target_repo: companion_repo,
                   target_branch: "beam/branch-c",
                   pending_decision_id: dec_a.id
                 },
                 provider_server: provider
               )
    end

    test "Publishing handles push_conflict, prod_automation_detected, provider_timeout, target_params refresh, and :not_found reconcile abort",
         %{operator: operator, provider: provider, fixture: fixture, mirror_path: mirror_path} do
      candidate_sha = fixture.base_sha

      %{project: project, run: run, rev: rev} =
        seed_run_bundle(fixture, mirror_path,
          pr_automation_reaches_prod: "no",
          candidate_commit_sha: candidate_sha
        )

      _ev = insert_verified_candidate_evidence!(Repo, project, run, rev, candidate_sha)

      # 1. :push_conflict marks failed, and retry refreshes target_params_json (e.g. updated title) cleanly
      FakeProvider.inject_fault(:push_conflict, server: provider)

      assert {:error, :push_conflict} =
               Publishing.publish_draft_pr(
                 operator,
                 run.id,
                 %{request_id: "conflict-1", target_branch: "beam/retry-fix", title: "Old Title"},
                 provider_server: provider
               )

      [ea] = ExternalAction |> where([x], x.run_id == ^run.id) |> Repo.all()
      assert ea.status == "failed"

      # 2. :prod_automation_detected also marks failed cleanly
      FakeProvider.inject_fault(:prod_automation_detected, server: provider)

      assert {:error, :prod_automation_detected} =
               Publishing.publish_draft_pr(
                 operator,
                 run.id,
                 %{
                   request_id: "prod-detect-1",
                   target_branch: "beam/retry-fix",
                   title: "Second Title"
                 },
                 provider_server: provider
               )

      assert Repo.get!(ExternalAction, ea.id).status == "failed"

      # 3. :provider_timeout marks uncertain_needs_reconcile; reconcile_external_publish_action :not_found aborts cleanly!
      FakeProvider.inject_fault(:provider_timeout, server: provider)

      assert {:error, :provider_timeout} =
               Publishing.publish_draft_pr(
                 operator,
                 run.id,
                 %{
                   request_id: "timeout-1",
                   target_branch: "beam/retry-fix",
                   title: "Timeout Title"
                 },
                 provider_server: provider
               )

      ea_uncertain = Repo.get!(ExternalAction, ea.id)
      assert ea_uncertain.status == "uncertain_needs_reconcile"

      assert {:error, :publish_uncertain_needs_reconcile} =
               Publishing.publish_draft_pr(
                 operator,
                 run.id,
                 %{request_id: "blocked-by-uncertain", target_branch: "beam/retry-fix"},
                 provider_server: provider
               )

      assert {:ok, %{status: :not_found_aborted}} =
               Publishing.reconcile_external_publish_action(ea_uncertain,
                 provider_server: provider
               )

      assert Repo.get!(ExternalAction, ea.id).status == "aborted"

      # 4. Retry after abort succeeds with refreshed title in target_params_json!
      assert {:ok, ok_res} =
               Publishing.publish_draft_pr(
                 operator,
                 run.id,
                 %{
                   request_id: "retry-after-abort",
                   target_branch: "beam/retry-fix",
                   title: "Refreshed Final Title"
                 },
                 provider_server: provider
               )

      assert ok_res.pr.title == "Refreshed Final Title"

      assert Jason.decode!(ok_res.external_action.target_params_json)["title"] ==
               "Refreshed Final Title"
    end

    @tag :wal_db
    test "deliver_local_branch deduplicates concurrent same-request_id calls atomically and rejects payload conflict",
         %{operator: operator, fixture: fixture, mirror_path: mirror_path} do
      with_wal_db(fn repo_pid ->
        candidate_sha = fixture.base_sha

        %{project: project, run: run, rev: rev} =
          seed_run_bundle(fixture, mirror_path,
            pr_automation_reaches_prod: "unknown",
            candidate_commit_sha: candidate_sha
          )

        _ev = insert_verified_candidate_evidence!(Repo, project, run, rev, candidate_sha)

        t1 =
          Elixir.Task.async(fn ->
            Repo.put_dynamic_repo(repo_pid)

            Publishing.deliver_local_branch(operator, run.id, %{
              request_id: "local-atomic-req",
              branch_slug: "atomic-fix"
            })
          end)

        t2 =
          Elixir.Task.async(fn ->
            Repo.put_dynamic_repo(repo_pid)

            Publishing.deliver_local_branch(operator, run.id, %{
              request_id: "local-atomic-req",
              branch_slug: "atomic-fix"
            })
          end)

        results = Elixir.Task.await_many([t1, t2], 15_000)

        assert Enum.all?(
                 results,
                 &match?({:ok, %{local_branch: "refs/heads/beam/atomic-fix"}}, &1)
               )

        # Exactly ONE local_branch_delivered event emitted!
        delivered_count =
          RunEvent
          |> where([e], e.run_id == ^run.id and e.event_type == "local_branch_delivered")
          |> Repo.aggregate(:count)

        assert delivered_count == 1

        # Reusing same request_id with different branch_slug returns :request_id_conflict
        assert {:error, :request_id_conflict} =
                 Publishing.deliver_local_branch(operator, run.id, %{
                   request_id: "local-atomic-req",
                   branch_slug: "different-slug"
                 })
      end)
    end

    test "Critical read-only PR review satisfies Gate 3 via head_commit_sha while remaining non-writable",
         %{operator: operator, fixture: fixture, mirror_path: mirror_path} do
      %{run: ro_crit_run} =
        seed_run_bundle(fixture, mirror_path,
          read_only_mode: true,
          candidate_commit_sha: nil,
          risk_category: "critical",
          opus_final_review_required: true,
          pr_automation_reaches_prod: "no"
        )

      {:ok, gates_before} = Publishing.publish_gates(ro_crit_run.id)
      assert gates_before.writable? == false
      assert gates_before.critical_review_required? == true
      assert gates_before.critical_review_satisfied? == false
      assert :critical_review_required in gates_before.blockers

      {:ok, _} =
        Budget.record_human_critical_review(operator, ro_crit_run.id, %{
          candidate_commit_sha: ro_crit_run.head_commit_sha,
          request_id: "ro-human-crit-review",
          note: "Reviewed critical PR head commit"
        })

      {:ok, gates_after} = Publishing.publish_gates(ro_crit_run.id)
      assert gates_after.critical_review_satisfied? == true
      refute :critical_review_required in gates_after.blockers
      assert gates_after.writable? == false
      assert gates_after.can_publish_draft_pr? == false
      assert gates_after.can_deliver_local_branch? == false
    end

    @tag :wal_db
    test "Reconciler runs Phase E before Phase B on crashed publish attempt (zero worker_crashed clobber)",
         %{operator: operator, provider: provider, fixture: fixture, mirror_path: mirror_path} do
      with_wal_db(fn repo_pid ->
        candidate_sha = fixture.base_sha

        %{project: project, run: run, rev: rev} =
          seed_run_bundle(fixture, mirror_path,
            pr_automation_reaches_prod: "no",
            candidate_commit_sha: candidate_sha
          )

        _ev = insert_verified_candidate_evidence!(Repo, project, run, rev, candidate_sha)

        pub_task =
          %Task{}
          |> Task.changeset(%{
            id: Validations.uuid7(),
            run_id: run.id,
            plan_revision_id: rev.id,
            logical_key: "publish_phase_e_before_b",
            kind: "publish",
            objective: "Publish PR with mid-flight crash",
            expected_deliverable: "Draft PR #42",
            worker_profile: "deterministic_git",
            requires_worktree: false,
            write_paths_json: [],
            input_refs_json: [],
            permissions_json: %{"target_branch" => "beam/phase-order-42"},
            query_fingerprint: Validations.sha256_hex("pub_phase_order_fp"),
            status: "awaiting_approval"
          })
          |> Repo.insert!()

        {:ok, pub_dec} =
          Approvals.create_request(%{
            run_id: run.id,
            task_id: pub_task.id,
            decision_kind: "git_publish_pr",
            resource: %{target_branch: "beam/phase-order-42"},
            agent_rationale: "Approve draft PR"
          })

        {:ok, _} =
          Approvals.decide(operator, pub_dec.id, :approve_once, %{
            request_id: "approve-phase-order",
            expected_binding_digest: pub_dec.request_binding_digest
          })

        {:ok, %{attempt: pub_attempt}} = Scheduler.claim_next_task(run.id)

        FakeProvider.inject_fault(:crash_after_pr_accept, server: provider)

        {pid, ref} =
          spawn_monitor(fn ->
            Repo.put_dynamic_repo(repo_pid)
            Publishing.publish_task_attempt(pub_attempt.id, provider_server: provider)
          end)

        assert_receive {:DOWN, ^ref, :process, ^pid, {:crash_after_pr_accept, 42}}, 5_000
        assert FakeProvider.create_pr_count(provider) == 1
        assert Repo.get!(TaskAttempt, pub_attempt.id).outcome_status == "in_progress"

        # Reconcile: Phase E MUST run BEFORE Phase B so attempt completes cleanly without worker_crashed clobber!
        {:ok, summary} = Reconciler.reconcile_all(provider_server: provider)
        assert FakeProvider.create_pr_count(provider) == 1
        assert summary.reconciled_attempts == []

        reloaded_att = Repo.get!(TaskAttempt, pub_attempt.id)
        assert reloaded_att.outcome_status == "completed_valid"
        assert reloaded_att.reconciliation_status == "reconciled_clean"
        assert is_nil(reloaded_att.error_code)
        assert Repo.get!(Task, pub_task.id).status == "completed"

        refute Repo.exists?(
                 from e in RunEvent,
                   where: e.run_id == ^run.id and e.event_type == "attempt_reconciled_after_crash"
               )
      end)
    end

    test "Reconciler recovers interrupted CAS promotion (:already_promoted), preserves valid evidence, and broadcasts candidate change",
         %{fixture: fixture, mirror_path: mirror_path, state_dir: state_dir} do
      %{project: project, run: run, rev: rev, run_branch: run_branch} =
        seed_run_bundle(fixture, mirror_path)

      edit_task =
        %Task{}
        |> Task.changeset(%{
          id: Validations.uuid7(),
          run_id: run.id,
          plan_revision_id: rev.id,
          logical_key: "interrupted_cas_edit",
          kind: "edit",
          objective: "Interrupted CAS promotion edit",
          expected_deliverable: "Promoted commit",
          worker_profile: "haiku_edit",
          requires_worktree: true,
          write_paths_json: ["lib/pricing.ex"],
          input_refs_json: [],
          query_fingerprint: Validations.sha256_hex("interrupted_cas_fp"),
          status: "ready"
        })
        |> Repo.insert!()

      %TaskWriteReservation{}
      |> TaskWriteReservation.changeset(%{
        id: Validations.uuid7(),
        run_id: run.id,
        task_id: edit_task.id,
        path_norm: "lib/pricing.ex",
        is_active: false
      })
      |> Repo.insert!()

      {:ok, %{attempt: attempt}} = Scheduler.claim_next_task(run.id)

      {:ok, wt} =
        Worktree.create(mirror_path,
          task_kind: :edit,
          read_only_mode: false,
          base_commit_sha: fixture.base_sha,
          reserved_paths: ["lib/pricing.ex"],
          run_id: run.id,
          attempt_id: attempt.id,
          state_dir: state_dir
        )

      File.write!(
        Path.join(wt.worktree_path, "lib/pricing.ex"),
        "defmodule FixturePricing do\n  def apply_discount(cents, pct), do: cents - div(cents * pct, 100)\nend\n"
      )

      {:ok, promoted_sha} =
        Worktree.commit_verified_changes(wt.worktree_path, fixture.base_sha, ["lib/pricing.ex"],
          task_id: edit_task.id,
          attempt_id: attempt.id
        )

      # Simulate Step 5 evidence persisted + Step 6 CAS update-ref succeeded right before crash prior to Step 7!
      {:ok, _} = Worktree.update_ref_cas(mirror_path, run_branch, promoted_sha, fixture.base_sha)
      old_ev = insert_verified_candidate_evidence!(Repo, project, run, rev, fixture.base_sha)
      cand_ev = insert_verified_candidate_evidence!(Repo, project, run, rev, promoted_sha)

      Repo.query!(
        "UPDATE task_attempts SET worktree_path = ?1, result_commit_sha = ?2, process_status = 'running' WHERE id = ?3",
        [wt.worktree_path, promoted_sha, attempt.id]
      )

      Phoenix.PubSub.subscribe(Beam.PubSub, Events.run_topic(run.id))

      {:ok, recon_res} = Reconciler.reconcile_crashed_attempt(attempt.id)
      assert recon_res.already_promoted == true
      assert recon_res.commit_sha == promoted_sha
      assert Repo.get!(TaskAttempt, attempt.id).outcome_status == "completed_valid"
      assert Repo.get!(Task, edit_task.id).status == "completed"
      assert Repo.get!(Run, run.id).candidate_commit_sha == promoted_sha
      assert Repo.get!(Run, run.id).credits_estimated_outstanding_micros == 0
      # Freshly verified evidence for promoted_sha preserved; older base_sha evidence invalidated!
      assert Repo.get!(EvidenceItem, cand_ev.id).applicability_status == "valid"

      assert Repo.get!(EvidenceItem, old_ev.id).applicability_status ==
               "invalidated_commit_changed"

      # Both on_candidate_commit_changed and worktree_reconciled_already_promoted events broadcast post-commit!
      assert_receive {:run_event, %{event_type: "candidate_changed"}}
      assert_receive {:run_event, %{event_type: "worktree_reconciled_already_promoted"}}
    end

    test "Reconciler releases orphaned 'reserved' Opus turns, releases crashed credit estimate holds, and sweeps terminal worktree dirs",
         %{fixture: fixture, mirror_path: mirror_path, state_dir: state_dir} do
      %{run: run, rev: rev} =
        seed_run_bundle(fixture, mirror_path,
          risk_category: "complex",
          opus_turn_allowance: 2
        )

      # 1. Orphaned 'reserved' Opus turn (never dispatched)
      {:ok, opus_res} = Budget.reserve_opus_turn(run.id, "orphan-reserved-1", :strategy)
      assert Repo.get!(Run, run.id).opus_turns_reserved == 1
      assert Repo.get!(Run, run.id).credits_estimated_outstanding_micros > 0

      # 2. Crashed investigate attempt holding a credit estimate hold
      inv_task =
        %Task{}
        |> Task.changeset(%{
          id: Validations.uuid7(),
          run_id: run.id,
          plan_revision_id: rev.id,
          logical_key: "crashed_inv_hold",
          kind: "investigate",
          objective: "Investigate hold leak",
          expected_deliverable: "Notes",
          worker_profile: "haiku_read_only",
          requires_worktree: false,
          write_paths_json: [],
          input_refs_json: [],
          query_fingerprint: Validations.sha256_hex("crashed_inv_hold_fp"),
          status: "ready"
        })
        |> Repo.insert!()

      {:ok, %{attempt: inv_attempt}} = Scheduler.claim_next_task(run.id)
      assert Repo.get!(Run, run.id).credits_estimated_outstanding_micros >= 210_000

      # 3. Orphaned terminal worktree directory left behind on disk after completed_valid attempt
      done_task =
        %Task{}
        |> Task.changeset(%{
          id: Validations.uuid7(),
          run_id: run.id,
          plan_revision_id: rev.id,
          logical_key: "done_edit_orphan_wt",
          kind: "edit",
          objective: "Already completed edit",
          expected_deliverable: "Done",
          worker_profile: "haiku_edit",
          requires_worktree: true,
          write_paths_json: ["README.md"],
          input_refs_json: [],
          query_fingerprint: Validations.sha256_hex("done_edit_orphan_wt_fp"),
          status: "completed",
          finding_status: "accepted_confirmed"
        })
        |> Repo.insert!()

      now = Validations.utc_now_usec()

      done_attempt =
        %TaskAttempt{}
        |> TaskAttempt.changeset(%{
          id: Validations.uuid7(),
          run_id: run.id,
          task_id: done_task.id,
          attempt_number: 1,
          plan_revision: 1,
          worker_node: "test:1",
          base_commit_sha: fixture.base_sha,
          result_commit_sha: fixture.base_sha,
          process_status: "exited_ok",
          outcome_status: "completed_valid",
          started_at: now,
          heartbeat_at: now,
          finished_at: now
        })
        |> Repo.insert!()

      {:ok, orphan_wt} =
        Worktree.create(mirror_path,
          task_kind: :edit,
          read_only_mode: false,
          base_commit_sha: fixture.base_sha,
          reserved_paths: ["README.md"],
          run_id: run.id,
          attempt_id: done_attempt.id,
          state_dir: state_dir
        )

      assert File.dir?(orphan_wt.worktree_path)

      {:ok, summary} = Reconciler.reconcile_all(state_dir: state_dir)

      # Orphaned 'reserved' Opus turn released!
      assert [{res_id, {:ok, released_res}}] = summary.released_reserved_turns
      assert res_id == opus_res.id
      assert released_res.status == "released_before_dispatch"
      assert Repo.get!(BudgetReservation, opus_res.id).status == "released_before_dispatch"

      # Both Opus estimate hold AND crashed investigate attempt hold released -> 0 outstanding!
      reloaded_run = Repo.get!(Run, run.id)
      assert reloaded_run.opus_turns_reserved == 0
      assert reloaded_run.opus_turns_spent == 0
      assert reloaded_run.credits_estimated_outstanding_micros == 0
      assert Repo.get!(TaskAttempt, inv_attempt.id).outcome_status == "failed"
      assert Repo.get!(Task, inv_task.id).status == "ready"

      # Orphaned terminal worktree swept cleanly!
      assert orphan_wt.worktree_path in summary.swept_worktrees
      refute File.exists?(orphan_wt.worktree_path)
    end
  end
end
