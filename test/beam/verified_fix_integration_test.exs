defmodule Beam.VerifiedFixIntegrationTest do
  use Beam.DataCase, async: false

  alias Beam.{Auth, Budget, Publishing, Scheduler}
  alias Beam.Auth.LocalSession
  alias Beam.Connectors.FakeAzureDevOps
  alias Beam.Git.{CLI, FakeProvider, Integrator, Mirror, Worktree}
  alias Beam.Sandbox.Runners.FakeRunner

  alias Beam.Schemas.{
    BudgetReservation,
    EvidenceItem,
    PendingDecision,
    PlanRevision,
    Project,
    ResourceLock,
    Run,
    Task,
    TaskAttempt,
    TaskWriteReservation,
    Validations
  }

  alias Beam.TestSupport.GitFixture
  alias Beam.Verification.Runner, as: VerificationRunner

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
        "beam_m7_#{System.unique_integer([:positive, :monotonic])}"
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

  defp install_pricing_reproducer_evaluator! do
    # Deterministic pure-Elixir evaluator inspecting the read-only exported snapshot
    # without spawning any host shell command.
    FakeRunner.script_outcome("pricing_reproducer", fn spec ->
      pricing_path = Path.join(spec.source_path, "lib/pricing.ex")

      case File.read(pricing_path) do
        {:ok, src} ->
          if String.contains?(src, "cents - div(cents * pct, 100) - 1") do
            %{
              status: :failed,
              exit_code: 1,
              stdout: "",
              stderr: "FAIL: expected 900, got 899\n"
            }
          else
            if String.contains?(src, "cents - div(cents * pct, 100)") do
              %{
                status: :passed,
                exit_code: 0,
                stdout: "PASS: apply_discount(1000, 10) == 900\n",
                stderr: ""
              }
            else
              %{
                status: :failed,
                exit_code: 1,
                stdout: "",
                stderr: "FAIL: unexpected pricing implementation\n"
              }
            end
          end

        {:error, reason} ->
          %{status: :error, exit_code: nil, stdout: "", stderr: inspect(reason), reason: reason}
      end
    end)
  end

  defp seed_bug_fix_run(fixture, mirror_path, opts \\ []) do
    now = Validations.utc_now_usec()
    unique = System.unique_integer([:positive, :monotonic])
    risk_category = Keyword.get(opts, :risk_category, "routine")

    opus_allowance =
      Keyword.get(opts, :opus_turn_allowance, if(risk_category == "critical", do: 2, else: 0))

    named_checks = [
      %{
        "name" => "pricing_reproducer",
        "command" => ["elixir", "test/reproducer.exs"],
        "reproducer_path" => "test/reproducer.exs",
        "runner_profile" => "ex_sandbox_bwrap_offline",
        "preapproved_offline" => true
      }
    ]

    project =
      %Project{}
      |> Project.changeset(%{
        id: Validations.uuid7(),
        name: "pricing-proj-#{unique}",
        repo_url: fixture.bare_path,
        local_mirror_path: mirror_path,
        default_branch: fixture.default_branch,
        named_checks_json: named_checks,
        pr_automation_reaches_prod: "no",
        safe_publish_branch_prefix: "beam/"
      })
      |> Repo.insert!()

    run_id = Validations.uuid7()
    {:ok, run_branch} = Mirror.init_run_branch(mirror_path, run_id, fixture.base_sha)

    run =
      %Run{}
      |> Run.changeset(%{
        id: run_id,
        project_id: project.id,
        mode: "bug_fix",
        goal: "Fix off-by-one discount bug in lib/pricing.ex",
        read_only_mode: false,
        base_commit_sha: fixture.base_sha,
        head_commit_sha: fixture.base_sha,
        candidate_commit_sha: nil,
        run_branch: run_branch,
        environment_digest: @env_digest,
        status: "running",
        risk_category: risk_category,
        opus_turn_allowance: opus_allowance,
        opus_final_review_required: risk_category == "critical",
        credit_limit_micros: 5_000_000,
        time_limit_sec: 3600,
        deadline_at: DateTime.add(now, 3600, :second),
        policy_version_snapshot: project.policy_version
      })
      |> Repo.insert!()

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
        reason: "Bug fix workflow",
        proposal_json: %{"based_on_revision" => 0},
        status: "accepted",
        created_at: now
      })
      |> Repo.insert!()

    %{project: project, run: run, rev: rev, run_branch: run_branch}
  end

  defp insert_task!(run, rev, attrs) do
    unique = System.unique_integer([:positive, :monotonic])
    kind = Map.fetch!(attrs, :kind)

    base = %{
      id: Validations.uuid7(),
      run_id: run.id,
      plan_revision_id: rev.id,
      logical_key: "t_#{kind}_#{unique}",
      kind: kind,
      objective: "Execute #{kind}",
      expected_deliverable: "Verified #{kind} output",
      worker_profile:
        case kind do
          "reproduce" -> "deterministic_sandbox"
          "verify" -> "deterministic_sandbox"
          "edit" -> "haiku_edit"
          _ -> "haiku_read_only"
        end,
      requires_worktree: kind == "edit",
      write_paths_json:
        if(kind == "edit", do: Map.get(attrs, :write_paths_json, ["lib/pricing.ex"]), else: []),
      input_refs_json: [],
      query_fingerprint: Validations.sha256_hex("m7_fp_#{unique}"),
      check_name: if(kind in ["reproduce", "verify"], do: "pricing_reproducer", else: nil),
      status: "ready"
    }

    task =
      %Task{}
      |> Task.changeset(Map.merge(base, attrs))
      |> Repo.insert!()

    if kind == "edit" do
      for path <- Jason.decode!(task.write_paths_json) do
        %TaskWriteReservation{}
        |> TaskWriteReservation.changeset(%{
          id: Validations.uuid7(),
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

  defp fixed_pricing_source do
    """
    defmodule FixturePricing do
      @doc "Applies percentage discount (0..100) to integer cents."
      def apply_discount(cents, pct) when is_integer(cents) and is_integer(pct) do
        if pct > 0 do
          cents - div(cents * pct, 100)
        else
          cents
        end
      end
    end
    """
  end

  describe "M7 full verified-fix loop: reproducer baseline-FAIL -> worktree edit -> check-before-CAS -> candidate-PASS" do
    test "freezes reproducer on baseline failure, verifies fix before CAS promotion, and invalidates old evidence on candidate drift",
         %{
           operator: operator,
           provider: provider,
           integrator: integrator,
           fixture: fixture,
           mirror_path: mirror_path,
           state_dir: state_dir
         } do
      install_pricing_reproducer_evaluator!()

      %{project: project, run: run, rev: rev, run_branch: run_branch} =
        seed_bug_fix_run(fixture, mirror_path, risk_category: "critical", opus_turn_allowance: 2)

      # 1. Baseline reproduce task fails as expected and freezes runs.frozen_reproducer_digest
      repro_task = insert_task!(run, rev, %{kind: "reproduce", logical_key: "repro_pricing"})
      {:ok, %{attempt: repro_attempt}} = Scheduler.claim_next_task(run.id)
      assert repro_attempt.task_id == repro_task.id

      {:ok, repro_res} = VerificationRunner.run_reproducer(repro_task.id, repro_attempt.id)
      assert repro_res.reproduced? == true
      assert is_binary(repro_res.frozen_reproducer_digest)
      assert byte_size(repro_res.frozen_reproducer_digest) == 64
      assert repro_res.evidence_item.evidence_kind == "reproduction_failure"
      assert repro_res.evidence_item.certainty == "confirmed"
      assert repro_res.evidence_item.assertions_passed == false

      run_after_repro = Repo.get!(Run, run.id)
      assert run_after_repro.frozen_reproducer_digest == repro_res.frozen_reproducer_digest
      assert Repo.get!(Task, repro_task.id).status == "completed"
      assert Repo.get!(Task, repro_task.id).finding_status == "accepted_confirmed"

      # 2. Edit task fixes bug in isolated detached worktree
      edit_task =
        insert_task!(run, rev, %{
          kind: "edit",
          logical_key: "fix_pricing",
          write_paths_json: ["lib/pricing.ex"]
        })

      {:ok, %{attempt: edit_attempt}} = Scheduler.claim_next_task(run.id)
      assert edit_attempt.task_id == edit_task.id

      {:ok, wt} =
        Worktree.create(mirror_path,
          task_kind: :edit,
          read_only_mode: false,
          base_commit_sha: fixture.base_sha,
          reserved_paths: ["lib/pricing.ex"],
          run_id: run.id,
          attempt_id: edit_attempt.id,
          state_dir: state_dir
        )

      Repo.query!(
        "UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2",
        [
          wt.worktree_path,
          edit_attempt.id
        ]
      )

      File.write!(Path.join(wt.worktree_path, "lib/pricing.ex"), fixed_pricing_source())

      # 3. Git.Integrator executes 7-step check-before-CAS-promotion pipeline
      {:ok, int_res} = Integrator.integrate_attempt(edit_attempt.id, server: integrator)
      candidate_sha_1 = int_res.candidate_commit_sha
      assert candidate_sha_1 != fixture.base_sha
      assert int_res.run_branch == run_branch
      assert length(int_res.evidence_ids) == 1
      refute File.exists?(wt.worktree_path)

      # Verify run branch ref advanced via guarded CAS
      {:ok, ^candidate_sha_1} = Mirror.pin_commit(mirror_path, run_branch)

      # Verify task & attempt completed, write reservations cleared, candidate_commit_sha updated,
      # AND newly verified evidence preserved as valid!
      assert Repo.get!(Task, edit_task.id).status == "completed"
      assert Repo.get!(Task, edit_task.id).finding_status == "accepted_confirmed"
      assert Repo.get!(TaskAttempt, edit_attempt.id).outcome_status == "completed_valid"
      assert Repo.get!(TaskAttempt, edit_attempt.id).result_commit_sha == candidate_sha_1
      assert Repo.get!(Run, run.id).candidate_commit_sha == candidate_sha_1

      active_res_count =
        TaskWriteReservation
        |> where([r], r.task_id == ^edit_task.id and r.is_active == true)
        |> Repo.aggregate(:count)

      assert active_res_count == 0

      [cand_ev_id] = int_res.evidence_ids
      cand_ev = Repo.get!(EvidenceItem, cand_ev_id)
      assert cand_ev.evidence_kind == "verification_check"
      assert cand_ev.commit_sha == candidate_sha_1
      assert cand_ev.assertions_passed == true
      assert cand_ev.applicability_status == "valid"
      assert cand_ev.frozen_reproducer_digest == repro_res.frozen_reproducer_digest

      assert :applicable ==
               VerificationRunner.evidence_applicability(cand_ev, project,
                 run: Repo.get!(Run, run.id),
                 commit_sha: candidate_sha_1
               )

      # 4. Complete Critical Opus final review for candidate_sha_1 -> publish gates pass!
      {:ok, opus_res} =
        Budget.reserve_opus_turn(run.id, "final-rev-1", :final_review,
          candidate_commit_sha: candidate_sha_1
        )

      {:ok, _} = Budget.mark_turn_dispatched(opus_res.id)

      {:ok, _} =
        Budget.complete_opus_turn(opus_res.id, %{
          approved: true,
          candidate_commit_sha: candidate_sha_1
        })

      {:ok, gates_before_drift} = Publishing.publish_gates(run.id)
      assert gates_before_drift.checks_valid? == true
      assert gates_before_drift.critical_review_satisfied? == true
      assert gates_before_drift.can_publish_draft_pr? == true

      # 5. Candidate drift invalidates old evidence AND expires Critical Opus review!
      candidate_sha_2 = String.duplicate("d", 40)
      {:ok, _drift_res} = Budget.on_candidate_commit_changed(run.id, candidate_sha_2)

      invalidated_ev = Repo.get!(EvidenceItem, cand_ev_id)
      assert invalidated_ev.applicability_status == "invalidated_commit_changed"
      assert Repo.get!(BudgetReservation, opus_res.id).status == "expired_candidate_changed"
      assert is_nil(Repo.get!(Run, run.id).opus_final_review_candidate_sha)

      assert {:invalidated, :invalidated_commit_changed} ==
               VerificationRunner.evidence_applicability(invalidated_ev, project,
                 run: Repo.get!(Run, run.id),
                 commit_sha: candidate_sha_2
               )

      {:ok, gates_after_drift} = Publishing.publish_gates(run.id)
      assert gates_after_drift.checks_valid? == false
      assert gates_after_drift.critical_review_satisfied? == false
      assert gates_after_drift.can_publish_draft_pr? == false

      assert {:error, :verification_checks_not_valid} =
               Publishing.publish_draft_pr(
                 operator,
                 run.id,
                 %{request_id: "publish-after-drift"},
                 provider_server: provider
               )

      assert FakeProvider.push_count(provider) == 0
    end
  end

  describe "out-of-bounds edit, reproducer tamper, and failing candidate aborts" do
    test "out-of-bounds edit outside task_write_reservations aborts cleanly leaving run branch untouched",
         %{
           integrator: integrator,
           fixture: fixture,
           mirror_path: mirror_path,
           state_dir: state_dir
         } do
      install_pricing_reproducer_evaluator!()
      %{run: run, rev: rev, run_branch: run_branch} = seed_bug_fix_run(fixture, mirror_path)

      edit_task =
        insert_task!(run, rev, %{
          kind: "edit",
          logical_key: "oob_edit",
          write_paths_json: ["lib/pricing.ex"]
        })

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

      Repo.query!(
        "UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2",
        [
          wt.worktree_path,
          attempt.id
        ]
      )

      # Touch both reserved file AND unreserved README.md
      File.write!(Path.join(wt.worktree_path, "lib/pricing.ex"), fixed_pricing_source())
      File.write!(Path.join(wt.worktree_path, "README.md"), "# Unauthorized modification\n")

      assert {:error, {:path_reservation_violation, details}} =
               Integrator.integrate_attempt(attempt.id, server: integrator)

      assert "README.md" in details.out_of_bounds
      # Run branch MUST remain untouched at baseline SHA!
      assert {:ok, fixture.base_sha} == Mirror.pin_commit(mirror_path, run_branch)
      assert is_nil(Repo.get!(Run, run.id).candidate_commit_sha)
      assert Repo.get!(Task, edit_task.id).status == "failed"
      assert Repo.get!(TaskAttempt, attempt.id).error_code == "path_reservation_violation"
      refute File.exists?(wt.worktree_path)
    end

    test "reproducer-tamper edit aborts cleanly with :reproducer_tampered leaving run branch untouched",
         %{
           integrator: integrator,
           fixture: fixture,
           mirror_path: mirror_path,
           state_dir: state_dir
         } do
      install_pricing_reproducer_evaluator!()
      %{run: run, rev: rev, run_branch: run_branch} = seed_bug_fix_run(fixture, mirror_path)

      # Freeze baseline reproducer first
      repro_task = insert_task!(run, rev, %{kind: "reproduce", logical_key: "repro_for_tamper"})
      {:ok, %{attempt: repro_attempt}} = Scheduler.claim_next_task(run.id)
      {:ok, _} = VerificationRunner.run_reproducer(repro_task.id, repro_attempt.id)

      # Edit task reserves '.' so path_reservation passes, then tampers with test/reproducer.exs!
      edit_task =
        insert_task!(run, rev, %{
          kind: "edit",
          logical_key: "tamper_edit",
          write_paths_json: ["."]
        })

      {:ok, %{attempt: attempt}} = Scheduler.claim_next_task(run.id)

      {:ok, wt} =
        Worktree.create(mirror_path,
          task_kind: :edit,
          read_only_mode: false,
          base_commit_sha: fixture.base_sha,
          reserved_paths: ["."],
          run_id: run.id,
          attempt_id: attempt.id,
          state_dir: state_dir
        )

      Repo.query!(
        "UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2",
        [
          wt.worktree_path,
          attempt.id
        ]
      )

      File.write!(Path.join(wt.worktree_path, "test/reproducer.exs"), ~s[IO.puts("FAKE PASS")\n])

      assert {:error, :reproducer_tampered} =
               Integrator.integrate_attempt(attempt.id, server: integrator)

      # Run branch MUST remain untouched!
      assert {:ok, fixture.base_sha} == Mirror.pin_commit(mirror_path, run_branch)
      assert is_nil(Repo.get!(Run, run.id).candidate_commit_sha)
      assert Repo.get!(Task, edit_task.id).status == "failed"
      assert Repo.get!(TaskAttempt, attempt.id).error_code == "reproducer_tampered"
      refute File.exists?(wt.worktree_path)
    end

    test "edit that still fails reproducer check aborts BEFORE CAS promotion leaving run branch untouched",
         %{
           integrator: integrator,
           fixture: fixture,
           mirror_path: mirror_path,
           state_dir: state_dir
         } do
      install_pricing_reproducer_evaluator!()
      %{run: run, rev: rev, run_branch: run_branch} = seed_bug_fix_run(fixture, mirror_path)

      repro_task = insert_task!(run, rev, %{kind: "reproduce", logical_key: "repro_for_fail"})
      {:ok, %{attempt: repro_attempt}} = Scheduler.claim_next_task(run.id)
      {:ok, _} = VerificationRunner.run_reproducer(repro_task.id, repro_attempt.id)

      edit_task =
        insert_task!(run, rev, %{
          kind: "edit",
          logical_key: "broken_edit",
          write_paths_json: ["lib/pricing.ex"]
        })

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

      Repo.query!(
        "UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2",
        [
          wt.worktree_path,
          attempt.id
        ]
      )

      # Write a comment without fixing the off-by-one bug
      broken = File.read!(Path.join(wt.worktree_path, "lib/pricing.ex")) <> "\n# still buggy\n"
      File.write!(Path.join(wt.worktree_path, "lib/pricing.ex"), broken)

      assert {:error, {:verification_failed, %{evidence_ids: [_ev_id]}}} =
               Integrator.integrate_attempt(attempt.id, server: integrator)

      assert {:ok, fixture.base_sha} == Mirror.pin_commit(mirror_path, run_branch)
      assert is_nil(Repo.get!(Run, run.id).candidate_commit_sha)
      assert Repo.get!(Task, edit_task.id).status == "failed"
      assert Repo.get!(TaskAttempt, attempt.id).error_code == "candidate_verification_failed"
      refute File.exists?(wt.worktree_path)
    end
  end

  describe "evidence_applicability drift detection" do
    test "detects policy, check, input, environment, and TTL drift cleanly", %{
      fixture: fixture,
      mirror_path: mirror_path
    } do
      %{project: project, run: run, rev: rev} = seed_bug_fix_run(fixture, mirror_path)
      now = Validations.utc_now_usec()
      inputs_digest = Beam.Sandbox.Policy.compute_inputs_digest([])
      [check_def] = Jason.decode!(project.named_checks_json)
      check_digest = Beam.Sandbox.Policy.compute_check_digest(check_def)

      composite =
        Beam.Sandbox.Policy.compute_composite_binding_digest(%{
          commit_sha: fixture.base_sha,
          inputs_digest: inputs_digest,
          check_digest: check_digest,
          frozen_reproducer_digest: nil,
          environment_digest: @env_digest,
          policy_version: project.policy_version
        })

      ev = %{
        applicability_status: "valid",
        evidence_kind: "verification_check",
        commit_sha: fixture.base_sha,
        inputs_digest: inputs_digest,
        check_digest: check_digest,
        frozen_reproducer_digest: nil,
        environment_digest: @env_digest,
        policy_version: project.policy_version,
        composite_binding_digest: composite,
        structured_payload_json: Jason.encode!(%{"check_name" => "pricing_reproducer"}),
        observed_at: now,
        freshness_ttl_sec: 300
      }

      assert :applicable ==
               VerificationRunner.evidence_applicability(ev, project,
                 commit_sha: fixture.base_sha,
                 now_utc: now
               )

      assert {:invalidated, :policy_version_changed} ==
               VerificationRunner.evidence_applicability(ev, %{project | policy_version: 2},
                 commit_sha: fixture.base_sha
               )

      assert {:invalidated, :invalidated_inputs_changed} ==
               VerificationRunner.evidence_applicability(ev, project,
                 commit_sha: fixture.base_sha,
                 inputs: [%{"new" => "fixture"}]
               )

      assert {:invalidated, :invalidated_env_changed} ==
               VerificationRunner.evidence_applicability(ev, project,
                 commit_sha: fixture.base_sha,
                 environment_digest: String.duplicate("9", 64)
               )

      assert {:invalidated, :stale_age} ==
               VerificationRunner.evidence_applicability(ev, project,
                 commit_sha: fixture.base_sha,
                 now_utc: DateTime.add(now, 600, :second)
               )

      altered_project = %{
        project
        | named_checks_json:
            Jason.encode!([Map.put(check_def, "command", ["elixir", "test/other.exs"])])
      }

      assert {:invalidated, :invalidated_check_changed} ==
               VerificationRunner.evidence_applicability(ev, altered_project,
                 commit_sha: fixture.base_sha
               )

      assert rev.run_id == run.id
    end
  end

  describe "Wave 1 regressions: frozen reproducer bypass/tamper, baseline-PASS rejection & Git.Integrator hardening" do
    test "unrelated passing verify task ('lint') does NOT stamp frozen_reproducer_digest or satisfy Publishing frozen reproducer gate",
         %{fixture: fixture, mirror_path: mirror_path} do
      install_pricing_reproducer_evaluator!()

      %{project: project, run: run, rev: rev} = seed_bug_fix_run(fixture, mirror_path)

      # Register an unrelated 'lint' check alongside 'pricing_reproducer'
      checks =
        Jason.decode!(project.named_checks_json) ++
          [
            %{
              "name" => "lint",
              "command" => ["mix", "format", "--check-formatted"],
              "runner_profile" => "ex_sandbox_bwrap_offline",
              "preapproved_offline" => true
            }
          ]

      Repo.query!("UPDATE projects SET named_checks_json = ?1 WHERE id = ?2", [
        Jason.encode!(checks),
        project.id
      ])

      # Freeze baseline reproducer
      repro_task = insert_task!(run, rev, %{kind: "reproduce", logical_key: "repro_p0_3"})
      {:ok, %{attempt: repro_attempt}} = Scheduler.claim_next_task(run.id)
      {:ok, repro_res} = VerificationRunner.run_reproducer(repro_task.id, repro_attempt.id)
      frozen_digest = repro_res.frozen_reproducer_digest

      # Set candidate SHA and execute an unrelated passing 'lint' verify task
      Repo.query!("UPDATE runs SET candidate_commit_sha = ?1 WHERE id = ?2", [
        fixture.base_sha,
        run.id
      ])

      lint_task =
        insert_task!(run, rev, %{kind: "verify", logical_key: "verify_lint", check_name: "lint"})

      {:ok, %{attempt: lint_attempt}} = Scheduler.claim_next_task(run.id)

      FakeRunner.script_outcome("lint", fn _spec ->
        %{status: :passed, exit_code: 0, stdout: "lint clean\n", stderr: ""}
      end)

      {:ok, lint_res} = VerificationRunner.run_verification(lint_task.id, lint_attempt.id)
      assert lint_res.passed? == true

      # P0-3: 'lint' MUST NOT be stamped with run.frozen_reproducer_digest!
      assert is_nil(lint_res.evidence_item.frozen_reproducer_digest)
      lint_payload = Jason.decode!(lint_res.evidence_item.structured_payload_json)
      assert lint_payload["kind"] == "check_result"
      assert lint_payload["reproducer_verified"] == false

      # Publishing gates MUST reject because frozen reproducer has not passed on candidate
      {:ok, gates} = Publishing.publish_gates(run.id)
      assert gates.checks_valid? == false
      assert :frozen_reproducer_not_verified_on_candidate in gates.blockers

      # Defense-in-depth: even if DB row were manually stamped with frozen_digest, check identity mismatch STILL blocks!
      Repo.query!("UPDATE evidence_items SET frozen_reproducer_digest = ?1 WHERE id = ?2", [
        frozen_digest,
        lint_res.evidence_item.id
      ])

      {:ok, gates_after_forged_stamp} = Publishing.publish_gates(run.id)
      assert gates_after_forged_stamp.checks_valid? == false
      assert :frozen_reproducer_not_verified_on_candidate in gates_after_forged_stamp.blockers
    end

    test "run_reproducer rejects baseline-PASS with :reproducer_did_not_fail_as_expected without setting frozen digest",
         %{fixture: fixture, mirror_path: mirror_path} do
      %{run: run, rev: rev} = seed_bug_fix_run(fixture, mirror_path)

      FakeRunner.script_outcome("pricing_reproducer", fn _spec ->
        %{status: :passed, exit_code: 0, stdout: "unexpected baseline pass\n", stderr: ""}
      end)

      repro_task =
        insert_task!(run, rev, %{kind: "reproduce", logical_key: "repro_baseline_pass"})

      {:ok, %{attempt: repro_attempt}} = Scheduler.claim_next_task(run.id)

      assert {:error, :reproducer_did_not_fail_as_expected} =
               VerificationRunner.run_reproducer(repro_task.id, repro_attempt.id)

      assert is_nil(Repo.get!(Run, run.id).frozen_reproducer_digest)
      assert Repo.get!(Task, repro_task.id).status == "failed"

      assert Repo.get!(TaskAttempt, repro_attempt.id).error_code ==
               "reproducer_did_not_fail_as_expected"

      assert is_nil(Repo.get!(ResourceLock, "sandbox_slot").owner_attempt_id)
    end

    test "verify_reproducer_integrity detects live fixture tamper, nil repro_path check/tree tamper, and symlink escape",
         %{fixture: fixture, mirror_path: mirror_path, state_dir: state_dir} do
      # 1. Live fixture tamper detection
      %{project: project, run: run, rev: rev} = seed_bug_fix_run(fixture, mirror_path)
      fixture_file = Path.join(state_dir, "repro_fixture.json")
      File.write!(fixture_file, ~s({"price": 1000}))

      FakeRunner.script_outcome("pricing_reproducer", fn _spec ->
        %{status: :failed, exit_code: 1, stdout: "", stderr: "FAIL: baseline bug"}
      end)

      repro_task =
        insert_task!(run, rev, %{
          kind: "reproduce",
          logical_key: "repro_with_fixture",
          input_refs_json: [%{"kind" => "local_snapshot", "host_path" => fixture_file}]
        })

      {:ok, %{attempt: repro_attempt}} = Scheduler.claim_next_task(run.id)
      {:ok, _} = VerificationRunner.run_reproducer(repro_task.id, repro_attempt.id)

      frozen_run = Repo.get!(Run, run.id)

      assert :ok ==
               VerificationRunner.verify_reproducer_integrity(
                 frozen_run,
                 project,
                 fixture.base_sha
               )

      # Mutate live fixture on disk -> MUST return :reproducer_tampered!
      File.write!(fixture_file, ~s({"price": 999999}))

      assert {:error, :reproducer_tampered} ==
               VerificationRunner.verify_reproducer_integrity(
                 frozen_run,
                 project,
                 fixture.base_sha
               )

      # Restore fixture and verify symlink reproducer_path inside worktree is rejected
      File.write!(fixture_file, ~s({"price": 1000}))
      wt_dir = Path.join(state_dir, "symlink_repro_wt")
      File.mkdir_p!(Path.join(wt_dir, "test"))
      outside_file = Path.join(state_dir, "outside_repro.exs")
      File.write!(outside_file, File.read!(Path.join(fixture.work_path, "test/reproducer.exs")))
      :ok = File.ln_s(outside_file, Path.join(wt_dir, "test/reproducer.exs"))

      assert {:error, :reproducer_tampered} ==
               VerificationRunner.verify_reproducer_integrity(
                 frozen_run,
                 project,
                 fixture.base_sha,
                 worktree_path: wt_dir
               )

      # 2. Nil repro_path (suite command like ["mix", "test"]) check definition & test/ tree tamper detection
      %{project: suite_proj, run: suite_run, rev: suite_rev} =
        seed_bug_fix_run(fixture, mirror_path)

      suite_checks = [
        %{
          "name" => "full_suite",
          "command" => ["mix", "test"],
          "runner_profile" => "ex_sandbox_bwrap_offline",
          "preapproved_offline" => true
        }
      ]

      Repo.query!("UPDATE projects SET named_checks_json = ?1 WHERE id = ?2", [
        Jason.encode!(suite_checks),
        suite_proj.id
      ])

      suite_proj = Repo.get!(Project, suite_proj.id)

      FakeRunner.script_outcome("full_suite", fn _spec ->
        %{status: :failed, exit_code: 1, stdout: "", stderr: "FAIL: suite bug"}
      end)

      suite_repro =
        insert_task!(suite_run, suite_rev, %{
          kind: "reproduce",
          logical_key: "repro_nil_path",
          check_name: "full_suite"
        })

      {:ok, %{attempt: suite_attempt}} = Scheduler.claim_next_task(suite_run.id)
      {:ok, _} = VerificationRunner.run_reproducer(suite_repro.id, suite_attempt.id)

      frozen_suite_run = Repo.get!(Run, suite_run.id)

      assert :ok ==
               VerificationRunner.verify_reproducer_integrity(
                 frozen_suite_run,
                 suite_proj,
                 fixture.base_sha
               )

      # Altering check command in project policy MUST be detected even when repro_path is nil!
      tampered_proj = %{
        suite_proj
        | named_checks_json: Jason.encode!([Map.put(hd(suite_checks), "command", ["true"])])
      }

      assert {:error, :reproducer_tampered} ==
               VerificationRunner.verify_reproducer_integrity(
                 frozen_suite_run,
                 tampered_proj,
                 fixture.base_sha
               )

      # Altering test/ directory in worktree MUST also be detected when repro_path is nil!
      {:ok, wt_suite} =
        Worktree.create(mirror_path,
          task_kind: :edit,
          read_only_mode: false,
          base_commit_sha: fixture.base_sha,
          reserved_paths: ["."],
          run_id: suite_run.id,
          attempt_id: Validations.uuid7(),
          state_dir: state_dir
        )

      on_exit(fn -> _ = Worktree.remove(mirror_path, wt_suite.worktree_path) end)

      assert :ok ==
               VerificationRunner.verify_reproducer_integrity(
                 frozen_suite_run,
                 suite_proj,
                 fixture.base_sha,
                 worktree_path: wt_suite.worktree_path
               )

      File.write!(
        Path.join(wt_suite.worktree_path, "test/reproducer.exs"),
        "IO.puts(:tampered)\n"
      )

      assert {:error, :reproducer_tampered} ==
               VerificationRunner.verify_reproducer_integrity(
                 frozen_suite_run,
                 suite_proj,
                 fixture.base_sha,
                 worktree_path: wt_suite.worktree_path
               )
    end

    test "Git.Integrator rejects pre-committed HEAD != base_commit_sha and inactive task_write_reservations",
         %{
           integrator: integrator,
           fixture: fixture,
           mirror_path: mirror_path,
           state_dir: state_dir
         } do
      install_pricing_reproducer_evaluator!()
      %{run: run, rev: rev, run_branch: run_branch} = seed_bug_fix_run(fixture, mirror_path)

      # 1. Pre-committed HEAD != base_commit_sha (worker sneaking a git commit in worktree)
      edit_task =
        insert_task!(run, rev, %{
          kind: "edit",
          logical_key: "sneaky_commit_edit",
          write_paths_json: ["lib/pricing.ex"]
        })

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

      Repo.query!(
        "UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2",
        [
          wt.worktree_path,
          attempt.id
        ]
      )

      # Worker sneaks a commit touching unreserved README.md + modifies reserved file
      File.write!(Path.join(wt.worktree_path, "README.md"), "# Smuggled out-of-bounds commit\n")

      git_env = [
        {"GIT_AUTHOR_NAME", "Sneaky"},
        {"GIT_AUTHOR_EMAIL", "sneaky@local"},
        {"GIT_COMMITTER_NAME", "Sneaky"},
        {"GIT_COMMITTER_EMAIL", "sneaky@local"}
      ]

      {:ok, _} =
        CLI.run_in_repo(wt.worktree_path, ["add", "README.md"],
          bare: false,
          read_only: false,
          env: git_env
        )

      {:ok, _} =
        CLI.run_in_repo(wt.worktree_path, ["commit", "-m", "sneaky"],
          bare: false,
          read_only: false,
          env: git_env
        )

      File.write!(Path.join(wt.worktree_path, "lib/pricing.ex"), fixed_pricing_source())

      assert {:error, {:head_commit_mismatch, %{expected_base_sha: expected_sha}}} =
               Integrator.integrate_attempt(attempt.id, server: integrator)

      assert expected_sha == fixture.base_sha
      assert {:ok, fixture.base_sha} == Mirror.pin_commit(mirror_path, run_branch)
      assert Repo.get!(Task, edit_task.id).status == "failed"
      assert Repo.get!(TaskAttempt, attempt.id).error_code == "head_commit_mismatch"

      # 2. Inactive task_write_reservations (is_active == false) MUST be rejected
      edit_task2 =
        insert_task!(run, rev, %{
          kind: "edit",
          logical_key: "inactive_res_edit",
          write_paths_json: ["lib/pricing.ex"]
        })

      {:ok, %{attempt: attempt2}} = Scheduler.claim_next_task(run.id)

      {:ok, wt2} =
        Worktree.create(mirror_path,
          task_kind: :edit,
          read_only_mode: false,
          base_commit_sha: fixture.base_sha,
          reserved_paths: ["lib/pricing.ex"],
          run_id: run.id,
          attempt_id: attempt2.id,
          state_dir: state_dir
        )

      Repo.query!(
        "UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2",
        [
          wt2.worktree_path,
          attempt2.id
        ]
      )

      Repo.query!("UPDATE task_write_reservations SET is_active = 0 WHERE task_id = ?1", [
        edit_task2.id
      ])

      File.write!(Path.join(wt2.worktree_path, "lib/pricing.ex"), fixed_pricing_source())

      assert {:error, :empty_write_reservations} =
               Integrator.integrate_attempt(attempt2.id, server: integrator)

      assert {:ok, fixture.base_sha} == Mirror.pin_commit(mirror_path, run_branch)
    end

    test "Git.Integrator multi-edit disjoint cherry-pick succeeds and conflicting multi-edit aborts with :needs_rebase",
         %{
           integrator: integrator,
           fixture: fixture,
           mirror_path: mirror_path,
           state_dir: state_dir
         } do
      install_pricing_reproducer_evaluator!()
      %{run: run, rev: rev, run_branch: run_branch} = seed_bug_fix_run(fixture, mirror_path)

      # Two edit tasks both created from base_sha:
      # Edit 1 fixes lib/pricing.ex; Edit 2 updates README.md (disjoint -> clean cherry-pick onto Edit 1's head!)
      edit1 =
        insert_task!(run, rev, %{
          kind: "edit",
          logical_key: "multi_edit_1",
          write_paths_json: ["lib/pricing.ex"]
        })

      edit2 =
        insert_task!(run, rev, %{
          kind: "edit",
          logical_key: "multi_edit_2",
          write_paths_json: ["README.md"]
        })

      {:ok, %{attempt: att1}} = Scheduler.claim_next_task(run.id, admission_limit: 4)
      {:ok, %{attempt: att2}} = Scheduler.claim_next_task(run.id, admission_limit: 4)
      assert att1.task_id == edit1.id
      assert att2.task_id == edit2.id

      {:ok, wt1} =
        Worktree.create(mirror_path,
          task_kind: :edit,
          read_only_mode: false,
          base_commit_sha: fixture.base_sha,
          reserved_paths: ["lib/pricing.ex"],
          run_id: run.id,
          attempt_id: att1.id,
          state_dir: state_dir
        )

      {:ok, wt2} =
        Worktree.create(mirror_path,
          task_kind: :edit,
          read_only_mode: false,
          base_commit_sha: fixture.base_sha,
          reserved_paths: ["README.md"],
          run_id: run.id,
          attempt_id: att2.id,
          state_dir: state_dir
        )

      Repo.query!(
        "UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2",
        [
          wt1.worktree_path,
          att1.id
        ]
      )

      Repo.query!(
        "UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2",
        [
          wt2.worktree_path,
          att2.id
        ]
      )

      File.write!(Path.join(wt1.worktree_path, "lib/pricing.ex"), fixed_pricing_source())
      File.write!(Path.join(wt2.worktree_path, "README.md"), "# Pricing fixture updated\n")

      {:ok, int1} = Integrator.integrate_attempt(att1.id, server: integrator)
      {:ok, int2} = Integrator.integrate_attempt(att2.id, server: integrator)

      assert int2.candidate_commit_sha != int1.candidate_commit_sha
      assert {:ok, int2.candidate_commit_sha} == Mirror.pin_commit(mirror_path, run_branch)

      # Now create Edit 3 from STALE base_sha conflicting with Edit 1's lines in lib/pricing.ex -> :needs_rebase!
      edit3 =
        insert_task!(run, rev, %{
          kind: "edit",
          logical_key: "conflict_edit_3",
          write_paths_json: ["lib/pricing.ex"]
        })

      {:ok, %{attempt: att3}} = Scheduler.claim_next_task(run.id)

      # Point attempt 3's base_commit_sha to stale fixture.base_sha
      Repo.query!("UPDATE task_attempts SET base_commit_sha = ?1 WHERE id = ?2", [
        fixture.base_sha,
        att3.id
      ])

      {:ok, wt3} =
        Worktree.create(mirror_path,
          task_kind: :edit,
          read_only_mode: false,
          base_commit_sha: fixture.base_sha,
          reserved_paths: ["lib/pricing.ex"],
          run_id: run.id,
          attempt_id: att3.id,
          state_dir: state_dir
        )

      Repo.query!(
        "UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2",
        [
          wt3.worktree_path,
          att3.id
        ]
      )

      File.write!(
        Path.join(wt3.worktree_path, "lib/pricing.ex"),
        "defmodule FixturePricing do\n  def apply_discount(cents, pct), do: cents - div(cents * pct, 99)\nend\n"
      )

      assert {:error, :needs_rebase} = Integrator.integrate_attempt(att3.id, server: integrator)
      assert Repo.get!(TaskAttempt, att3.id).error_code == "needs_rebase"
      assert Repo.get!(Task, edit3.id).status == "failed"
      # Run branch MUST stay at int2's head!
      assert {:ok, int2.candidate_commit_sha} == Mirror.pin_commit(mirror_path, run_branch)
    end

    @tag :wal_db
    test "Git.Integrator retries transient sandbox_slot contention cleanly and preserves worktree on exhausted wait",
         %{
           integrator: integrator,
           fixture: fixture,
           mirror_path: mirror_path,
           state_dir: state_dir
         } do
      with_wal_db(fn repo_pid ->
        install_pricing_reproducer_evaluator!()
        %{run: run, rev: rev, run_branch: run_branch} = seed_bug_fix_run(fixture, mirror_path)

        edit_task =
          insert_task!(run, rev, %{
            kind: "edit",
            logical_key: "slot_retry_edit",
            write_paths_json: ["lib/pricing.ex"]
          })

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

        Repo.query!(
          "UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2",
          [
            wt.worktree_path,
            attempt.id
          ]
        )

        File.write!(Path.join(wt.worktree_path, "lib/pricing.ex"), fixed_pricing_source())

        # Hold sandbox_slot in SQLite as if a verify task is briefly using it
        now = Validations.utc_now_usec()
        future_iso = now |> DateTime.add(300, :second) |> Validations.iso8601_usec()

        busy_verify =
          insert_task!(run, rev, %{
            kind: "verify",
            logical_key: "busy_verify_holder",
            status: "running"
          })

        busy_att =
          %TaskAttempt{}
          |> TaskAttempt.changeset(%{
            id: Validations.uuid7(),
            run_id: run.id,
            task_id: busy_verify.id,
            attempt_number: 1,
            plan_revision: 1,
            worker_node: "test:1",
            base_commit_sha: fixture.base_sha,
            process_status: "running",
            outcome_status: "in_progress",
            started_at: now,
            heartbeat_at: now
          })
          |> Repo.insert!()

        Repo.query!(
          """
          UPDATE resource_locks
          SET owner_run_id = ?1, owner_task_id = ?2, owner_attempt_id = ?3, owner_token = 'busy-tok',
              acquired_at = ?4, lease_expires_at = ?5
          WHERE lock_name = 'sandbox_slot'
          """,
          [run.id, busy_verify.id, busy_att.id, Validations.iso8601_usec(now), future_iso]
        )

        # 1. With tiny wait budget, returns {:error, {:lock_unavailable, "sandbox_slot"}} WITHOUT deleting worktree or failing task!
        assert {:error, {:lock_unavailable, "sandbox_slot"}} =
                 Integrator.integrate_attempt(attempt.id,
                   server: integrator,
                   sandbox_slot_max_wait_ms: 25,
                   sandbox_slot_retry_delay_ms: 10
                 )

        assert File.dir?(wt.worktree_path)
        assert Repo.get!(Task, edit_task.id).status == "awaiting_integration"
        assert {:ok, fixture.base_sha} == Mirror.pin_commit(mirror_path, run_branch)

        # 2. Release sandbox_slot concurrently while Integrator is retrying -> succeeds cleanly!
        releaser =
          Elixir.Task.async(fn ->
            Repo.put_dynamic_repo(repo_pid)

            receive do
            after
              60 -> :ok
            end

            Repo.query!(
              """
              UPDATE resource_locks
              SET owner_run_id = NULL, owner_task_id = NULL, owner_attempt_id = NULL,
                  owner_token = NULL, acquired_at = NULL, lease_expires_at = NULL
              WHERE lock_name = 'sandbox_slot'
              """,
              []
            )
          end)

        assert {:ok, int_res} =
                 Integrator.integrate_attempt(attempt.id,
                   server: integrator,
                   sandbox_slot_max_wait_ms: 3_000,
                   sandbox_slot_retry_delay_ms: 20
                 )

        Elixir.Task.await(releaser, 5_000)
        assert {:ok, int_res.candidate_commit_sha} == Mirror.pin_commit(mirror_path, run_branch)
        assert Repo.get!(Task, edit_task.id).status == "completed"
      end)
    end

    test "Git.Integrator pauses non-destructively in awaiting_approval when Step 5 returns {:approval_needed, decision}",
         %{
           integrator: integrator,
           fixture: fixture,
           mirror_path: mirror_path,
           state_dir: state_dir
         } do
      FakeAzureDevOps.reset()

      %{project: project, run: run, rev: rev, run_branch: run_branch} =
        seed_bug_fix_run(fixture, mirror_path)

      permitted_connectors = [
        %{
          "connector" => "azure_devops",
          "enabled" => true,
          "scope" => "read_only",
          "organization" => "Demo",
          "project" => "Shop",
          "repository" => "fixtures",
          "allowed_paths" => ["/checkout/"]
        }
      ]

      Repo.query!("UPDATE projects SET permitted_connectors_json = ?1 WHERE id = ?2", [
        Jason.encode!(permitted_connectors),
        project.id
      ])

      edit_task =
        insert_task!(run, rev, %{
          kind: "edit",
          logical_key: "approval_pause_edit",
          write_paths_json: ["lib/pricing.ex"]
        })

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

      on_exit(fn -> _ = Worktree.remove(mirror_path, wt.worktree_path) end)

      Repo.query!(
        "UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2",
        [
          wt.worktree_path,
          attempt.id
        ]
      )

      File.write!(Path.join(wt.worktree_path, "lib/pricing.ex"), fixed_pricing_source())

      ext_res = %{
        connector: "azure_devops",
        organization: "Demo",
        project: "Shop",
        repository: "fixtures",
        commit_sha: String.duplicate("c", 40),
        path: "/checkout/order.json"
      }

      assert {:approval_needed, %PendingDecision{} = decision} =
               Integrator.integrate_attempt(attempt.id,
                 server: integrator,
                 external_resource: ext_res
               )

      assert decision.status == "pending"
      assert decision.task_id == edit_task.id

      # Task paused in awaiting_approval (NOT failed!), worktree & candidate preserved, run_branch untouched, git slot released!
      assert Repo.get!(Task, edit_task.id).status == "awaiting_approval"
      reloaded_att = Repo.get!(TaskAttempt, attempt.id)
      assert reloaded_att.outcome_status == "awaiting_approval"
      assert is_binary(reloaded_att.result_commit_sha)
      assert File.dir?(wt.worktree_path)
      assert {:ok, fixture.base_sha} == Mirror.pin_commit(mirror_path, run_branch)
      assert is_nil(Repo.get!(ResourceLock, "git_integration_slot").owner_attempt_id)
    end
  end
end
