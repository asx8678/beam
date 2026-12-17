defmodule Beam.VerifiedFixIntegrationTest do
  use Beam.DataCase, async: false

  alias Beam.{Auth, Budget, Publishing, Scheduler}
  alias Beam.Auth.LocalSession
  alias Beam.Git.{FakeProvider, Integrator, Mirror, Worktree}
  alias Beam.Sandbox.Runners.FakeRunner

  alias Beam.Schemas.{
    BudgetReservation,
    EvidenceItem,
    PlanRevision,
    Project,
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
    opus_allowance = Keyword.get(opts, :opus_turn_allowance, if(risk_category == "critical", do: 2, else: 0))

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
      write_paths_json: if(kind == "edit", do: Map.get(attrs, :write_paths_json, ["lib/pricing.ex"]), else: []),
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
      edit_task = insert_task!(run, rev, %{kind: "edit", logical_key: "fix_pricing", write_paths_json: ["lib/pricing.ex"]})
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

      Repo.query!("UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2", [
        wt.worktree_path,
        edit_attempt.id
      ])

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
      {:ok, opus_res} = Budget.reserve_opus_turn(run.id, "final-rev-1", :final_review, candidate_commit_sha: candidate_sha_1)
      {:ok, _} = Budget.mark_turn_dispatched(opus_res.id)
      {:ok, _} = Budget.complete_opus_turn(opus_res.id, %{approved: true, candidate_commit_sha: candidate_sha_1})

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
         %{integrator: integrator, fixture: fixture, mirror_path: mirror_path, state_dir: state_dir} do
      install_pricing_reproducer_evaluator!()
      %{run: run, rev: rev, run_branch: run_branch} = seed_bug_fix_run(fixture, mirror_path)

      edit_task = insert_task!(run, rev, %{kind: "edit", logical_key: "oob_edit", write_paths_json: ["lib/pricing.ex"]})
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

      Repo.query!("UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2", [
        wt.worktree_path,
        attempt.id
      ])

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
         %{integrator: integrator, fixture: fixture, mirror_path: mirror_path, state_dir: state_dir} do
      install_pricing_reproducer_evaluator!()
      %{run: run, rev: rev, run_branch: run_branch} = seed_bug_fix_run(fixture, mirror_path)

      # Freeze baseline reproducer first
      repro_task = insert_task!(run, rev, %{kind: "reproduce", logical_key: "repro_for_tamper"})
      {:ok, %{attempt: repro_attempt}} = Scheduler.claim_next_task(run.id)
      {:ok, _} = VerificationRunner.run_reproducer(repro_task.id, repro_attempt.id)

      # Edit task reserves '.' so path_reservation passes, then tampers with test/reproducer.exs!
      edit_task = insert_task!(run, rev, %{kind: "edit", logical_key: "tamper_edit", write_paths_json: ["."]})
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

      Repo.query!("UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2", [
        wt.worktree_path,
        attempt.id
      ])

      File.write!(Path.join(wt.worktree_path, "test/reproducer.exs"), ~s[IO.puts("FAKE PASS")\n])

      assert {:error, :reproducer_tampered} = Integrator.integrate_attempt(attempt.id, server: integrator)

      # Run branch MUST remain untouched!
      assert {:ok, fixture.base_sha} == Mirror.pin_commit(mirror_path, run_branch)
      assert is_nil(Repo.get!(Run, run.id).candidate_commit_sha)
      assert Repo.get!(Task, edit_task.id).status == "failed"
      assert Repo.get!(TaskAttempt, attempt.id).error_code == "reproducer_tampered"
      refute File.exists?(wt.worktree_path)
    end

    test "edit that still fails reproducer check aborts BEFORE CAS promotion leaving run branch untouched",
         %{integrator: integrator, fixture: fixture, mirror_path: mirror_path, state_dir: state_dir} do
      install_pricing_reproducer_evaluator!()
      %{run: run, rev: rev, run_branch: run_branch} = seed_bug_fix_run(fixture, mirror_path)

      repro_task = insert_task!(run, rev, %{kind: "reproduce", logical_key: "repro_for_fail"})
      {:ok, %{attempt: repro_attempt}} = Scheduler.claim_next_task(run.id)
      {:ok, _} = VerificationRunner.run_reproducer(repro_task.id, repro_attempt.id)

      edit_task = insert_task!(run, rev, %{kind: "edit", logical_key: "broken_edit", write_paths_json: ["lib/pricing.ex"]})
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

      Repo.query!("UPDATE task_attempts SET worktree_path = ?1, process_status = 'running' WHERE id = ?2", [
        wt.worktree_path,
        attempt.id
      ])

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
    test "detects policy, check, input, environment, and TTL drift cleanly", %{fixture: fixture, mirror_path: mirror_path} do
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

      assert :applicable == VerificationRunner.evidence_applicability(ev, project, commit_sha: fixture.base_sha, now_utc: now)

      assert {:invalidated, :policy_version_changed} ==
               VerificationRunner.evidence_applicability(ev, %{project | policy_version: 2}, commit_sha: fixture.base_sha)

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
               VerificationRunner.evidence_applicability(ev, altered_project, commit_sha: fixture.base_sha)

      assert rev.run_id == run.id
    end
  end
end
