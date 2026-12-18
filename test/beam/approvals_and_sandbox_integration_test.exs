defmodule Beam.ApprovalsAndSandboxIntegrationTest do
  use Beam.DataCase, async: false

  alias Beam.{Approvals, Auth, Events, Scheduler}
  alias Beam.Auth.LocalSession
  alias Beam.Connectors.FakeAzureDevOps
  alias Beam.Connectors.Source.FetchResult
  alias Beam.Recovery.Reconciler
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Runners.{BlockedLocal, FakeRunner}

  alias Beam.Schemas.{
    ArtifactRecord,
    ExternalAction,
    PendingDecision,
    PlanRevision,
    Project,
    ResourceLock,
    Run,
    RunEvent,
    Task,
    Validations
  }

  alias Beam.Verification.Runner, as: VerificationRunner

  @base_sha String.duplicate("a", 40)
  @head_sha String.duplicate("b", 40)
  @alt_sha String.duplicate("c", 40)
  @ext_sha "7b4f0c2" <> String.duplicate("9", 33)
  @env_digest String.duplicate("e", 64)

  setup do
    {:ok, _} = LocalSession.ensure_initialized()
    token = LocalSession.read_operator_token()
    {:ok, operator} = Auth.authenticate_token(token)

    FakeRunner.reset()
    FakeAzureDevOps.reset()

    fixtures_dir =
      Path.join(
        System.tmp_dir!(),
        "beam_m6_fixtures_#{System.unique_integer([:positive, :monotonic])}"
      )

    File.mkdir_p!(fixtures_dir)

    on_exit(fn ->
      FakeRunner.reset()
      FakeAzureDevOps.reset()
      File.rm_rf(fixtures_dir)
    end)

    {:ok, operator: operator, fixtures_dir: fixtures_dir}
  end

  defp seed_project_and_run(repo \\ Repo) do
    now = Validations.utc_now_usec()
    unique = System.unique_integer([:positive, :monotonic])

    named_checks = [
      %{
        "name" => "checkout_regression",
        "command" => ["mix", "test", "test/checkout_test.exs"],
        "runner_profile" => "ex_sandbox_bwrap_offline",
        "preapproved_offline" => true
      }
    ]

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

    project =
      %Project{}
      |> Project.changeset(%{
        id: Validations.uuid7(),
        name: "m6-shop-#{unique}",
        repo_url: "https://example.local/demo/shop.git",
        default_branch: "main",
        named_checks_json: named_checks,
        permitted_connectors_json: permitted_connectors
      })
      |> repo.insert!()

    run =
      %Run{}
      |> Run.changeset(%{
        id: Validations.uuid7(),
        project_id: project.id,
        mode: "goal",
        goal: "Verify checkout regression with pinned fixture",
        read_only_mode: false,
        base_commit_sha: @base_sha,
        head_commit_sha: @head_sha,
        candidate_commit_sha: @head_sha,
        run_branch: "refs/beam/runs/run-#{unique}",
        environment_digest: @env_digest,
        status: "running",
        risk_category: "routine",
        credit_limit_micros: 5_000_000,
        time_limit_sec: 3600,
        deadline_at: DateTime.add(now, 3600, :second),
        policy_version_snapshot: project.policy_version
      })
      |> repo.insert!()

    plan_rev =
      %PlanRevision{}
      |> PlanRevision.changeset(%{
        id: Validations.uuid7(),
        run_id: run.id,
        revision_number: 1,
        based_on_revision: 0,
        kind: "initial",
        planner_model: "haiku_5_5",
        planner_effort: "default",
        reason: "M6 test plan",
        proposal_json: %{"based_on_revision" => 0},
        status: "accepted",
        created_at: now
      })
      |> repo.insert!()

    %{project: project, run: run, plan_rev: plan_rev}
  end

  defp insert_task!(repo, run, plan_rev, attrs) do
    unique = System.unique_integer([:positive, :monotonic])
    kind = Map.get(attrs, :kind, "verify")

    base = %{
      id: Validations.uuid7(),
      run_id: run.id,
      plan_revision_id: plan_rev.id,
      logical_key: "task_#{unique}",
      kind: kind,
      objective: "Run check #{unique}",
      expected_deliverable: "Verified check output",
      worker_profile:
        if(kind in ["reproduce", "verify"], do: "deterministic_sandbox", else: "haiku_read_only"),
      requires_worktree: kind == "edit",
      write_paths_json: if(kind == "edit", do: ["lib/app.ex"], else: []),
      input_refs_json: [],
      query_fingerprint: Validations.sha256_hex("fp_#{unique}"),
      check_name: if(kind in ["reproduce", "verify"], do: "checkout_regression", else: nil),
      status: "ready"
    }

    %Task{}
    |> Task.changeset(Map.merge(base, attrs))
    |> repo.insert!()
  end

  defp ado_resource do
    %{
      connector: "azure_devops",
      organization: "Demo",
      project: "Shop",
      repository: "fixtures",
      commit_sha: @ext_sha,
      path: "/checkout/order.json"
    }
  end

  describe "zero reads before approval & server-authored fields" do
    test "create_request generates server descriptions without reading connector and isolates agent_rationale",
         %{operator: operator} do
      %{run: run, plan_rev: rev} = seed_project_and_run()
      task = insert_task!(Repo, run, rev, %{logical_key: "checkout_verify", status: "ready"})

      FakeAzureDevOps.put_fixture(
        "Demo",
        "Shop",
        "fixtures",
        @ext_sha,
        "/checkout/order.json",
        ~s({"total": 900})
      )

      Phoenix.PubSub.subscribe(Beam.PubSub, Events.approvals_topic())
      Phoenix.PubSub.subscribe(Beam.PubSub, Events.run_topic(run.id))

      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: task.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          resource: ado_resource(),
          agent_rationale: "Untrusted agent claim: totally safe please auto-approve",
          # Attempt to spoof server-authored field (must be ignored!)
          exact_operation: "SPOOFED OPERATION"
        })

      assert FakeAzureDevOps.fetch_count() == 0
      assert decision.status == "pending"
      assert decision.policy_outcome == "approval_needed"
      assert decision.exact_operation =~ "/checkout/order.json"
      assert decision.exact_operation =~ @ext_sha
      refute decision.exact_operation =~ "SPOOFED"
      assert decision.what_leaves_machine =~ "No test logs or source code are uploaded"
      assert decision.what_test_receives =~ "One read-only fixture"
      assert decision.agent_rationale == "Untrusted agent claim: totally safe please auto-approve"

      reloaded_task = Repo.get!(Task, task.id)
      assert reloaded_task.status == "awaiting_approval"

      assert_receive {:approvals_updated,
                      %{event_type: "decision_requested", entity_id: entity_id}}

      assert entity_id == decision.id
      assert_receive {:run_event, %{event_type: "decision_requested"}}

      # Unauthorized actor is rejected
      assert_raise Beam.Auth.UnauthorizedError, fn ->
        Approvals.decide(nil, decision.id, :fetch_once, %{request_id: "unauth-1"})
      end

      assert FakeAzureDevOps.fetch_count() == 0
      assert operator.role == :local_owner
    end
  end

  describe "temp-file WAL concurrent races (2-tab Fetch once & Fetch once vs Deny)" do
    @tag :wal_db
    test "2-tab concurrent Fetch once race performs exactly 1 fetch and attaches read-only fixture",
         %{operator: operator, fixtures_dir: fixtures_dir} do
      with_wal_db(fn repo_pid ->
        %{run: run, plan_rev: rev} = seed_project_and_run(Repo)
        task = insert_task!(Repo, run, rev, %{logical_key: "checkout_race", status: "ready"})

        secret_pat = "ado_super_secret_pat_for_m6_race_test"
        FakeAzureDevOps.set_secret(secret_pat)

        FakeAzureDevOps.put_fixture(
          "Demo",
          "Shop",
          "fixtures",
          @ext_sha,
          "/checkout/order.json",
          ~s({"order_id": "ord-42", "total_cents": 900})
        )

        {:ok, decision} =
          Approvals.create_request(%{
            run_id: run.id,
            task_id: task.id,
            decision_kind: "test_access_fetch",
            check_name: "checkout_regression",
            resource: ado_resource(),
            agent_rationale: "Need pinned order fixture for checkout regression"
          })

        assert FakeAzureDevOps.fetch_count() == 0

        # Launch two concurrent tabs with distinct request_ids racing on the same pending decision
        t1 =
          Elixir.Task.async(fn ->
            Repo.put_dynamic_repo(repo_pid)

            Approvals.decide(
              operator,
              decision.id,
              :fetch_once,
              %{
                request_id: "tab-1-req",
                expected_binding_digest: decision.request_binding_digest,
                expected_policy_version: decision.policy_version
              },
              fixtures_dir: fixtures_dir
            )
          end)

        t2 =
          Elixir.Task.async(fn ->
            Repo.put_dynamic_repo(repo_pid)

            Approvals.decide(
              operator,
              decision.id,
              :fetch_once,
              %{
                request_id: "tab-2-req",
                expected_binding_digest: decision.request_binding_digest,
                expected_policy_version: decision.policy_version
              },
              fixtures_dir: fixtures_dir
            )
          end)

        results = Elixir.Task.await_many([t1, t2], 15_000)

        winners = Enum.filter(results, &match?({:ok, _}, &1))
        losers = Enum.filter(results, &match?({:error, _}, &1))

        assert length(winners) == 1
        assert length(losers) == 1
        assert [{:error, {:already_decided, "approved_consumed"}}] = losers
        assert FakeAzureDevOps.fetch_count() == 1

        [{:ok, win_res}] = winners
        assert win_res.decision.status == "approved_consumed"
        assert win_res.external_action.status == "succeeded"
        assert win_res.artifact.artifact_kind == "fetched_fixture"
        assert win_res.artifact.sha256_digest == win_res.external_action.payload_digest

        # Replay of winning request_id returns cached response with 0 extra fetches
        {:ok, replay_res} =
          Approvals.decide(
            operator,
            decision.id,
            :fetch_once,
            %{
              request_id: win_res.decision.decision_request_id,
              expected_binding_digest: decision.request_binding_digest,
              expected_policy_version: decision.policy_version
            },
            fixtures_dir: fixtures_dir
          )

        assert replay_res.replayed == true
        assert FakeAzureDevOps.fetch_count() == 1

        # Reusing same request_id with tampered params fails with :request_id_conflict
        assert {:error, :request_id_conflict} =
                 Approvals.decide(
                   operator,
                   decision.id,
                   :deny,
                   %{
                     request_id: win_res.decision.decision_request_id,
                     expected_binding_digest: decision.request_binding_digest
                   },
                   fixtures_dir: fixtures_dir
                 )

        # Task is now 'ready' with the read-only fixture attached and can execute offline
        reloaded_task = Repo.get!(Task, task.id)
        assert reloaded_task.status == "ready"
        refs = Jason.decode!(reloaded_task.input_refs_json)
        assert [fixture_ref] = refs
        assert fixture_ref["read_only"] == true
        assert fixture_ref["sha256"] == win_res.artifact.sha256_digest
        assert File.regular?(fixture_ref["host_path"])
        refute inspect(fixture_ref) =~ secret_pat

        # Execute verification check via FakeRunner reading the mounted disposable fixture
        {:ok, %{attempt: attempt}} = Scheduler.claim_next_task(run.id)

        FakeRunner.script_outcome("checkout_regression", fn spec ->
          FakeRunner.evaluate_disposable_fixtures(spec, fn files ->
            content = Map.values(files) |> List.first("")

            if String.contains?(content, "ord-42") do
              {:pass, "checkout verified with fixture"}
            else
              {:fail, "missing fixture"}
            end
          end)
        end)

        {:ok, verify_res} = VerificationRunner.run_verification(task.id, attempt.id)
        assert verify_res.passed? == true
        refute verify_res.evidence_item.summary_redacted =~ secret_pat
      end)
    end

    @tag :wal_db
    test "concurrent Fetch once vs Deny race picks exactly 1 winner cleanly",
         %{operator: operator, fixtures_dir: fixtures_dir} do
      with_wal_db(fn repo_pid ->
        %{run: run, plan_rev: rev} = seed_project_and_run(Repo)
        task = insert_task!(Repo, run, rev, %{logical_key: "fetch_vs_deny", status: "ready"})

        FakeAzureDevOps.put_fixture(
          "Demo",
          "Shop",
          "fixtures",
          @ext_sha,
          "/checkout/order.json",
          ~s({"ok": true})
        )

        {:ok, decision} =
          Approvals.create_request(%{
            run_id: run.id,
            task_id: task.id,
            decision_kind: "test_access_fetch",
            check_name: "checkout_regression",
            resource: ado_resource(),
            agent_rationale: "Race fetch vs deny"
          })

        t_fetch =
          Elixir.Task.async(fn ->
            Repo.put_dynamic_repo(repo_pid)

            {:fetch,
             Approvals.decide(
               operator,
               decision.id,
               :fetch_once,
               %{
                 request_id: "race-fetch",
                 expected_binding_digest: decision.request_binding_digest
               },
               fixtures_dir: fixtures_dir
             )}
          end)

        t_deny =
          Elixir.Task.async(fn ->
            Repo.put_dynamic_repo(repo_pid)

            {:deny,
             Approvals.decide(
               operator,
               decision.id,
               :deny,
               %{
                 request_id: "race-deny",
                 expected_binding_digest: decision.request_binding_digest
               },
               fixtures_dir: fixtures_dir
             )}
          end)

        [{:fetch, fetch_res}, {:deny, deny_res}] =
          Elixir.Task.await_many([t_fetch, t_deny], 15_000)

        case {fetch_res, deny_res} do
          {{:ok, _}, {:error, {:already_decided, "approved_consumed"}}} ->
            assert FakeAzureDevOps.fetch_count() == 1
            assert Repo.get!(PendingDecision, decision.id).status == "approved_consumed"

          {{:error, {:already_decided, "denied"}}, {:ok, _}} ->
            assert FakeAzureDevOps.fetch_count() == 0
            assert Repo.get!(PendingDecision, decision.id).status == "denied"
            assert Repo.get!(Task, task.id).status == "blocked"

          other ->
            flunk("Unexpected race result: #{inspect(other)}")
        end
      end)
    end
  end

  describe "denial, expiry, drift invalidation, and nullable task_id decisions" do
    test "denial leaves dependent check unverified while independent work continues", %{
      operator: operator
    } do
      %{run: run, plan_rev: rev} = seed_project_and_run()
      dependent = insert_task!(Repo, run, rev, %{logical_key: "dependent_check", status: "ready"})

      independent =
        insert_task!(Repo, run, rev, %{
          logical_key: "independent_investigate",
          kind: "investigate",
          status: "ready"
        })

      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: dependent.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          resource: ado_resource(),
          agent_rationale: "Optional external fixture"
        })

      {:ok, %{decision: denied}} =
        Approvals.decide(operator, decision.id, :deny, %{
          request_id: "deny-1",
          expected_binding_digest: decision.request_binding_digest
        })

      assert denied.status == "denied"
      assert FakeAzureDevOps.fetch_count() == 0

      dep_after = Repo.get!(Task, dependent.id)
      assert dep_after.status == "blocked"
      assert dep_after.finding_status == "unverified"

      # Independent task is unaffected and claimed cleanly by Scheduler!
      {:ok, %{task: claimed}} = Scheduler.claim_next_task(run.id)
      assert claimed.id == independent.id
    end

    test "expiry via decide and expire_stale_decisions handles both task-scoped and nullable task_id decisions",
         %{operator: operator} do
      %{run: run, plan_rev: rev} = seed_project_and_run()
      task = insert_task!(Repo, run, rev, %{logical_key: "expiring_check", status: "ready"})

      independent =
        insert_task!(Repo, run, rev, %{
          logical_key: "indep_after_expiry",
          kind: "investigate",
          status: "ready"
        })

      past_now = DateTime.add(Validations.utc_now_usec(), -600, :second)

      {:ok, task_decision} =
        Approvals.create_request(
          %{
            run_id: run.id,
            task_id: task.id,
            decision_kind: "test_access_fetch",
            check_name: "checkout_regression",
            resource: ado_resource(),
            ttl_sec: 60,
            agent_rationale: "Short-lived fetch"
          },
          now_utc: past_now
        )

      assert {:error, :decision_expired} =
               Approvals.decide(operator, task_decision.id, :fetch_once, %{
                 request_id: "late-approve",
                 expected_binding_digest: task_decision.request_binding_digest
               })

      assert Repo.get!(PendingDecision, task_decision.id).status == "expired"
      assert Repo.get!(Task, task.id).status == "blocked"
      assert Repo.get!(Task, task.id).finding_status == "unverified"
      assert FakeAzureDevOps.fetch_count() == 0

      # Independent task still claims cleanly
      {:ok, %{task: claimed}} = Scheduler.claim_next_task(run.id)
      assert claimed.id == independent.id

      # Nullable task_id (run-scoped decision): expiry + denial both work cleanly without crashing
      {:ok, run_decision_exp} =
        Approvals.create_request(
          %{
            run_id: run.id,
            task_id: nil,
            decision_kind: "human_critical_review",
            ttl_sec: 60,
            agent_rationale: "Critical candidate review"
          },
          now_utc: past_now
        )

      assert is_nil(run_decision_exp.task_id)
      {:ok, %{expired_ids: expired_ids}} = Approvals.expire_stale_decisions(run_id: run.id)
      assert run_decision_exp.id in expired_ids
      assert Repo.get!(PendingDecision, run_decision_exp.id).status == "expired"

      {:ok, run_decision_deny} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: nil,
          decision_kind: "budget_increase",
          resource: %{delta: 1},
          agent_rationale: "Request +1 Opus turn"
        })

      {:ok, %{decision: denied_run_dec}} =
        Approvals.decide(operator, run_decision_deny.id, :deny, %{
          request_id: "deny-run-scoped",
          expected_binding_digest: run_decision_deny.request_binding_digest
        })

      assert denied_run_dec.status == "denied"
    end

    test "commit drift, policy_version drift, and input drift invalidate pending approvals", %{
      operator: operator
    } do
      %{project: project, run: run, plan_rev: rev} = seed_project_and_run()
      t_commit = insert_task!(Repo, run, rev, %{logical_key: "drift_commit", status: "ready"})
      t_inputs = insert_task!(Repo, run, rev, %{logical_key: "drift_inputs", status: "ready"})
      t_policy = insert_task!(Repo, run, rev, %{logical_key: "drift_policy", status: "ready"})

      # 1. Commit SHA drift
      {:ok, d_commit} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: t_commit.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          resource: ado_resource(),
          agent_rationale: "Commit drift test"
        })

      Repo.query!("UPDATE runs SET candidate_commit_sha = ?1 WHERE id = ?2", [@alt_sha, run.id])

      assert {:error, :decision_invalidated_drift} =
               Approvals.decide(operator, d_commit.id, :fetch_once, %{
                 request_id: "drift-commit-req",
                 expected_binding_digest: d_commit.request_binding_digest
               })

      assert Repo.get!(PendingDecision, d_commit.id).status == "invalidated"

      # Restore candidate SHA for input drift test
      Repo.query!("UPDATE runs SET candidate_commit_sha = ?1 WHERE id = ?2", [@head_sha, run.id])

      # 2. Task inputs drift
      {:ok, d_inputs} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: t_inputs.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          resource: ado_resource(),
          agent_rationale: "Inputs drift test"
        })

      Repo.query!("UPDATE tasks SET input_refs_json = ?1 WHERE id = ?2", [
        Jason.encode!([%{"kind" => "snapshot", "sha256" => String.duplicate("1", 64)}]),
        t_inputs.id
      ])

      assert {:error, :decision_invalidated_drift} =
               Approvals.decide(operator, d_inputs.id, :fetch_once, %{
                 request_id: "drift-inputs-req",
                 expected_binding_digest: d_inputs.request_binding_digest
               })

      assert Repo.get!(PendingDecision, d_inputs.id).status == "invalidated"

      # 3. Project policy_version drift (both proactive via Projects.update_project and live check)
      {:ok, d_policy} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: t_policy.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          resource: ado_resource(),
          agent_rationale: "Policy drift test"
        })

      # Simulate direct DB bump to exercise live drift check inside Approvals.decide
      Repo.query!("UPDATE projects SET policy_version = policy_version + 1 WHERE id = ?1", [
        project.id
      ])

      assert {:error, :decision_invalidated_drift} =
               Approvals.decide(operator, d_policy.id, :fetch_once, %{
                 request_id: "drift-policy-req",
                 expected_binding_digest: d_policy.request_binding_digest
               })

      assert Repo.get!(PendingDecision, d_policy.id).status == "invalidated"
      assert FakeAzureDevOps.fetch_count() == 0
      assert project.policy_version == 1
    end
  end

  describe "crash-after-fetch durable-receipt reconciliation (0 second fetch)" do
    @tag :wal_db
    test "crash after durable receipt reconciles cleanly on restart without a second external fetch",
         %{operator: operator, fixtures_dir: fixtures_dir} do
      with_wal_db(fn repo_pid ->
        %{run: run, plan_rev: rev} = seed_project_and_run(Repo)
        task = insert_task!(Repo, run, rev, %{logical_key: "crash_fetch_check", status: "ready"})

        FakeAzureDevOps.put_fixture(
          "Demo",
          "Shop",
          "fixtures",
          @ext_sha,
          "/checkout/order.json",
          ~s({"reconciled": true, "amount": 900})
        )

        {:ok, decision} =
          Approvals.create_request(%{
            run_id: run.id,
            task_id: task.id,
            decision_kind: "test_access_fetch",
            check_name: "checkout_regression",
            resource: ado_resource(),
            agent_rationale: "Fetch before crash"
          })

        # Approve atomically first without executing inline
        {:ok, %{external_action: ext_action}} =
          Approvals.decide(
            operator,
            decision.id,
            :fetch_once,
            %{
              request_id: "crash-fetch-req",
              expected_binding_digest: decision.request_binding_digest
            },
            execute_fetch: false
          )

        assert ext_action.status == "planned"
        assert FakeAzureDevOps.fetch_count() == 0

        # Inject crash right after durable fixture + receipt write, BEFORE SQLite commit
        FakeAzureDevOps.inject_fault(:crash_after_fetch_before_db_commit)

        {pid, ref} =
          spawn_monitor(fn ->
            Repo.put_dynamic_repo(repo_pid)
            Approvals.execute_approved_fetch(decision.id, fixtures_dir: fixtures_dir)
          end)

        assert_receive {:DOWN, ^ref, :process, ^pid,
                        {:crash_after_fetch_before_db_commit, action_id, receipt_path}},
                       5_000

        assert action_id == ext_action.id
        assert File.regular?(receipt_path)
        assert FakeAzureDevOps.fetch_count() == 1

        # DB still reflects in_flight (crash happened before SQLite commit)
        assert Repo.get!(ExternalAction, ext_action.id).status == "in_flight"
        assert Repo.get!(Task, task.id).status == "awaiting_approval"

        # Restart reconciliation inspects the durable receipt and finalizes WITHOUT a second fetch!
        {:ok, summary} = Reconciler.reconcile_all(fixtures_dir: fixtures_dir)
        assert FakeAzureDevOps.fetch_count() == 1
        assert [{^action_id, {:ok, reconciled_info}}] = summary.reconciled_fetches
        assert reconciled_info.external_action.status == "succeeded"
        assert reconciled_info.artifact.artifact_kind == "fetched_fixture"

        # Task is now 'ready' with the verified read-only fixture attached
        reloaded_task = Repo.get!(Task, task.id)
        assert reloaded_task.status == "ready"

        assert [%{"external_action_id" => ^action_id, "read_only" => true}] =
                 Jason.decode!(reloaded_task.input_refs_json)

        assert Repo.get!(ArtifactRecord, reconciled_info.artifact.id).sha256_digest ==
                 reconciled_info.external_action.payload_digest
      end)
    end
  end

  describe "blocked_no_override & fail-closed isolation enforcement" do
    test "production access and missing Linux isolation produce blocked_no_override rejecting forged override",
         %{operator: operator} do
      %{run: run, plan_rev: rev} = seed_project_and_run()
      prod_task = insert_task!(Repo, run, rev, %{logical_key: "prod_attempt", status: "ready"})

      iso_task =
        insert_task!(Repo, run, rev, %{logical_key: "missing_isolation", status: "ready"})

      # 1. Production access -> blocked_no_override
      {:blocked, blocked_prod} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: prod_task.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          target_env: "production",
          resource: ado_resource(),
          agent_rationale: "Try reading production directly"
        })

      assert blocked_prod.policy_outcome == "blocked"
      assert blocked_prod.status == "blocked_no_override"
      assert blocked_prod.blocker_remediation =~ "sanitized"
      assert Repo.get!(Task, prod_task.id).status == "blocked"
      assert FakeAzureDevOps.fetch_count() == 0

      # Every forged override or decision action MUST fail with :policy_blocked_no_override
      for forged_action <- [:override, "override", :fetch_once, :approve_once, :deny] do
        assert {:error, :policy_blocked_no_override} =
                 Approvals.decide(operator, blocked_prod.id, forged_action, %{
                   request_id: "forged-#{forged_action}",
                   expected_binding_digest: blocked_prod.request_binding_digest
                 })
      end

      assert Repo.get!(PendingDecision, blocked_prod.id).status == "blocked_no_override"
      assert FakeAzureDevOps.fetch_count() == 0

      # 2. Missing Linux isolation (BlockedLocal on macOS) -> fail closed with 0 host execution
      {:ok, %{attempt: iso_attempt}} =
        Scheduler.claim_next_task(run.id)
        |> case do
          {:ok, res} -> {:ok, res}
        end

      assert iso_attempt.task_id == iso_task.id

      assert {:error,
              {:policy_blocked,
               %Policy.PolicyDecision{policy_rule: :missing_linux_isolation, overridable: false}}} =
               VerificationRunner.run_verification(iso_task.id, iso_attempt.id,
                 runner: BlockedLocal,
                 runner_opts: [runner: BlockedLocal]
               )

      assert FakeRunner.stats().total_runs == 0
      assert Repo.get!(Task, iso_task.id).status == "blocked"

      blocked_records = Approvals.list_decisions(run.id, status: "blocked_no_override")
      assert length(blocked_records) >= 2
    end
  end

  describe "Wave 1 regressions" do
    test "budget_increase derives delta strictly from immutable decision binding and rejects client override or unbounded delta",
         %{operator: operator} do
      %{run: run} = seed_project_and_run()

      # Unbounded or non-positive deltas rejected at request creation
      assert {:error, :invalid_budget_delta} =
               Approvals.create_request(%{
                 run_id: run.id,
                 decision_kind: "budget_increase",
                 resource: %{delta: 50},
                 agent_rationale: "Unbounded turn grab"
               })

      assert {:error, :invalid_budget_delta} =
               Approvals.create_request(%{
                 run_id: run.id,
                 decision_kind: "budget_increase",
                 resource: %{delta: 0},
                 agent_rationale: "Zero delta"
               })

      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          decision_kind: "budget_increase",
          resource: %{delta: 1},
          agent_rationale: "Request +1 Opus turn"
        })

      assert Jason.decode!(decision.resource_canonical)["delta"] == 1
      prev_allowance = Repo.get!(Run, run.id).opus_turn_allowance

      # Forged client delta or opus_turns_delta cannot override bound delta
      assert {:error, :budget_delta_mismatch} =
               Approvals.decide(operator, decision.id, :approve_once, %{
                 request_id: "forged-delta-1",
                 expected_binding_digest: decision.request_binding_digest,
                 delta: 5
               })

      assert {:error, :budget_delta_mismatch} =
               Approvals.decide(operator, decision.id, :approve_once, %{
                 request_id: "forged-delta-2",
                 expected_binding_digest: decision.request_binding_digest,
                 opus_turns_delta: 9
               })

      assert Repo.get!(Run, run.id).opus_turn_allowance == prev_allowance
      assert Repo.get!(PendingDecision, decision.id).status == "pending"

      # Approving cleanly without mismatched override applies exact bound delta (+1)
      assert {:ok, %{decision: approved}} =
               Approvals.decide(operator, decision.id, :approve_once, %{
                 request_id: "valid-delta-1",
                 expected_binding_digest: decision.request_binding_digest
               })

      assert approved.status == "approved_consumed"
      assert Repo.get!(Run, run.id).opus_turn_allowance == prev_allowance + 1
    end

    test "explicit expires_at is clamped to [30s, 900s] on all decision kinds and require_binding_digest defaults to true",
         %{operator: operator} do
      %{run: run, plan_rev: rev} = seed_project_and_run()
      task = insert_task!(Repo, run, rev, %{logical_key: "ttl_clamp_task", status: "ready"})
      now = Validations.utc_now_usec()

      # General decision: too far in future clamped to +900s; too short clamped to +30s
      {:ok, far_dec} =
        Approvals.create_request(
          %{
            run_id: run.id,
            decision_kind: "scope_expansion",
            resource: %{scope: "far"},
            expires_at: DateTime.add(now, 86_400, :second),
            agent_rationale: "Long TTL attempt"
          },
          now_utc: now
        )

      assert DateTime.diff(far_dec.expires_at, now, :second) == 900

      {:ok, short_dec} =
        Approvals.create_request(
          %{
            run_id: run.id,
            decision_kind: "scope_expansion",
            resource: %{scope: "short"},
            expires_at: DateTime.add(now, 5, :second),
            agent_rationale: "Short TTL attempt"
          },
          now_utc: now
        )

      assert DateTime.diff(short_dec.expires_at, now, :second) == 30

      # test_access_fetch also clamps explicit expires_at within [30s, 900s]
      {:ok, fetch_dec} =
        Approvals.create_request(
          %{
            run_id: run.id,
            task_id: task.id,
            decision_kind: "test_access_fetch",
            check_name: "checkout_regression",
            resource: ado_resource(),
            expires_at: DateTime.add(now, 7200, :second),
            agent_rationale: "Long fetch TTL attempt"
          },
          now_utc: now
        )

      assert DateTime.diff(fetch_dec.expires_at, now, :second) == 900

      # Default require_binding_digest: true rejects interactive approval missing expected_binding_digest
      assert {:error, :decision_invalidated_drift} =
               Approvals.decide(operator, far_dec.id, :approve_once, %{
                 request_id: "missing-digest-1"
               })

      assert Repo.get!(PendingDecision, far_dec.id).status == "invalidated"

      # Explicit opt-out require_binding_digest: false still works when explicitly passed
      assert {:ok, %{decision: opted_out}} =
               Approvals.decide(
                 operator,
                 short_dec.id,
                 :approve_once,
                 %{request_id: "opt-out-digest-1"},
                 now_utc: now,
                 require_binding_digest: false
               )

      assert opted_out.status == "approved_consumed"
    end

    test "in_flight external_action blocks both Approvals.create_request and Approvals.decide",
         %{operator: operator} do
      %{run: run, plan_rev: rev} = seed_project_and_run()
      task = insert_task!(Repo, run, rev, %{logical_key: "in_flight_guard_task", status: "ready"})

      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: task.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          resource: ado_resource(),
          agent_rationale: "First request"
        })

      # Insert an in_flight external action for the same task
      %ExternalAction{}
      |> ExternalAction.changeset(%{
        id: Validations.uuid7(),
        run_id: run.id,
        task_id: task.id,
        pending_decision_id: decision.id,
        action_kind: "connector_fetch",
        idempotency_key: Validations.sha256_hex("in-flight-guard-key"),
        candidate_commit_sha: run.candidate_commit_sha,
        target_params_json: decision.resource_canonical,
        status: "in_flight",
        dispatched_at: Validations.utc_now_usec()
      })
      |> Repo.insert!()

      # create_request MUST block while in_flight exists for task
      assert {:error, :reconcile_uncertain_fetch_first} =
               Approvals.create_request(%{
                 run_id: run.id,
                 task_id: task.id,
                 decision_kind: "test_access_fetch",
                 check_name: "checkout_regression",
                 resource: ado_resource(),
                 agent_rationale: "Duplicate while in_flight"
               })

      # decide MUST block while in_flight exists for task/decision
      assert {:error, :reconcile_uncertain_fetch_first} =
               Approvals.decide(operator, decision.id, :fetch_once, %{
                 request_id: "decide-while-in-flight",
                 expected_binding_digest: decision.request_binding_digest
               })
    end

    test "finalize_reconciled_fetch rejects outside fixture_path, symlinks, mismatched resource_canonical, and oversized payloads",
         %{operator: operator, fixtures_dir: fixtures_dir} do
      %{run: run, plan_rev: rev} = seed_project_and_run()
      task = insert_task!(Repo, run, rev, %{logical_key: "receipt_verify_task", status: "ready"})

      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: task.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          resource: ado_resource(),
          agent_rationale: "Receipt verification test"
        })

      {:ok, %{external_action: ext_action}} =
        Approvals.decide(
          operator,
          decision.id,
          :fetch_once,
          %{
            request_id: "receipt-verify-req",
            expected_binding_digest: decision.request_binding_digest
          },
          execute_fetch: false
        )

      valid_body = ~s({"ok": true})
      valid_sha = Validations.sha256_hex(valid_body)
      canonical = Jason.decode!(ext_action.target_params_json)

      # 1. Path outside fixtures_dir rejected
      outside_dir =
        Path.join(
          System.tmp_dir!(),
          "beam_outside_#{System.unique_integer([:positive, :monotonic])}"
        )

      File.mkdir_p!(outside_dir)
      outside_file = Path.join(outside_dir, valid_sha)
      File.write!(outside_file, valid_body)
      on_exit(fn -> File.rm_rf(outside_dir) end)

      outside_res = %FetchResult{
        connector: "azure_devops",
        external_action_id: ext_action.id,
        resource_canonical: canonical,
        fixture_path: outside_file,
        receipt_path: Path.join([fixtures_dir, "receipts", "#{ext_action.id}.json"]),
        content_sha256: valid_sha,
        byte_size: byte_size(valid_body),
        format: :json,
        fetched_at: Validations.utc_now_usec(),
        reconciled_from_receipt: true
      }

      assert {:error, {:fixture_verification_failed, :fixture_path_outside_fixtures_dir}} =
               Approvals.finalize_reconciled_fetch(ext_action.id, outside_res,
                 fixtures_dir: fixtures_dir
               )

      # 2. Symlink inside fixtures_dir rejected
      symlink_path = Path.join(fixtures_dir, valid_sha)
      :ok = File.ln_s(outside_file, symlink_path)

      symlink_res = %{outside_res | fixture_path: symlink_path}

      assert {:error, {:fixture_verification_failed, {:invalid_fixture_file_type, :symlink}}} =
               Approvals.finalize_reconciled_fetch(ext_action.id, symlink_res,
                 fixtures_dir: fixtures_dir
               )

      File.rm!(symlink_path)

      # 3. Mismatched resource_canonical rejected
      real_fixture = Path.join(fixtures_dir, valid_sha)
      File.write!(real_fixture, valid_body)

      tampered_canonical_res = %{
        outside_res
        | fixture_path: real_fixture,
          resource_canonical: Map.put(canonical, "path", "/checkout/other.json")
      }

      assert {:error, {:fixture_verification_failed, :resource_canonical_mismatch}} =
               Approvals.finalize_reconciled_fetch(ext_action.id, tampered_canonical_res,
                 fixtures_dir: fixtures_dir
               )

      # 4. Payload exceeding hard 10 MiB ceiling rejected
      oversized_res = %{outside_res | fixture_path: real_fixture, byte_size: 11 * 1024 * 1024}

      assert {:error, {:fixture_verification_failed, {:payload_too_large, _}}} =
               Approvals.finalize_reconciled_fetch(ext_action.id, oversized_res,
                 fixtures_dir: fixtures_dir,
                 max_bytes: 50 * 1024 * 1024
               )

      assert Repo.get!(ExternalAction, ext_action.id).status == "planned"
    end

    test "effort_mismatch_fallback approval clears effort_mismatch_json, downgrades to Haiku standard (0 silent Opus), and unblocks task",
         %{operator: operator} do
      %{run: run, plan_rev: rev} = seed_project_and_run()

      effort_task =
        insert_task!(Repo, run, rev, %{
          logical_key: "effort_blocked_task",
          kind: "investigate",
          status: "ready"
        })

      policy_task =
        insert_task!(Repo, run, rev, %{logical_key: "policy_blocked_task", status: "ready"})

      # Create an unrelated policy-blocked task that MUST remain blocked!
      {:blocked, _policy_block} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: policy_task.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          target_env: "production",
          resource: ado_resource(),
          agent_rationale: "Unrelated production block"
        })

      mismatch = Jason.encode!(%{"requested_effort" => "max", "active_effort" => "default"})

      Repo.query!(
        """
        UPDATE runs
        SET effort_mismatch_json = ?1,
            effort_fallback_policy = 'block_and_ask',
            active_planner = 'haiku_max',
            requested_effort = 'max',
            active_effort = 'default',
            status = 'blocked',
            blocker_summary = 'ACP effort mismatch'
        WHERE id = ?2
        """,
        [mismatch, run.id]
      )

      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: effort_task.id,
          decision_kind: "effort_mismatch_fallback",
          agent_rationale:
            "Haiku Max unavailable; request operator approval to downgrade to Haiku standard"
        })

      assert Repo.get!(Task, effort_task.id).status == "awaiting_approval"

      # Forged silent-Opus fallback parameter is rejected
      assert {:error, :silent_opus_fallback_forbidden} =
               Approvals.decide(operator, decision.id, :approve_once, %{
                 request_id: "forged-opus-fallback",
                 expected_binding_digest: decision.request_binding_digest,
                 effort_fallback_policy: "escalate_to_opus"
               })

      assert Repo.get!(PendingDecision, decision.id).status == "pending"

      # Valid approval atomically clears mismatch, sets downgrade_to_haiku_standard, unblocks task, emits audit event
      assert {:ok, %{decision: approved, events: events}} =
               Approvals.decide(operator, decision.id, :approve_once, %{
                 request_id: "approve-effort-fallback",
                 expected_binding_digest: decision.request_binding_digest
               })

      assert approved.status == "approved_consumed"
      assert Enum.any?(events, &(&1.event_type == "effort_mismatch_resolved"))

      updated_run = Repo.get!(Run, run.id)
      assert is_nil(updated_run.effort_mismatch_json)
      assert updated_run.effort_fallback_policy == "downgrade_to_haiku_standard"
      assert updated_run.active_planner == "haiku_5_5"
      assert updated_run.status == "running"
      assert updated_run.opus_turn_allowance == 0
      assert updated_run.opus_turns_spent == 0

      assert Repo.get!(Task, effort_task.id).status == "ready"
      assert Repo.get!(Task, policy_task.id).status == "blocked"

      assert Repo.exists?(
               from e in RunEvent,
                 where: e.run_id == ^run.id and e.event_type == "effort_mismatch_resolved"
             )
    end

    test "Verification.Runner normalizes snapshot fixture keys (path & local source_ref) and releases sandbox_slot on early errors",
         %{fixtures_dir: fixtures_dir} do
      %{run: run, plan_rev: rev} = seed_project_and_run()

      snap1_path = Path.join(fixtures_dir, "snap_via_path.json")
      snap2_path = Path.join(fixtures_dir, "snap_via_source_ref.json")
      File.write!(snap1_path, ~s({"via": "path_key"}))
      File.write!(snap2_path, ~s({"via": "source_ref_key"}))

      snap_task =
        insert_task!(Repo, run, rev, %{
          logical_key: "verify_snapshot_keys",
          kind: "verify",
          input_refs_json: [
            %{
              "kind" => "local_snapshot",
              "name" => "s1",
              "path" => snap1_path,
              "sha256" => Validations.sha256_hex(~s({"via": "path_key"}))
            },
            %{"kind" => "local_snapshot", "name" => "s2", "source_ref" => snap2_path},
            %{"kind" => "metadata_uri", "source_ref" => "snapshot://virtual/ignored"}
          ]
        })

      {:ok, %{attempt: snap_attempt}} = Scheduler.claim_next_task(run.id)
      assert snap_attempt.task_id == snap_task.id

      FakeRunner.script_outcome("checkout_regression", fn spec ->
        FakeRunner.evaluate_disposable_fixtures(spec, fn files ->
          joined = files |> Map.values() |> Enum.join("\n")

          if String.contains?(joined, "path_key") and String.contains?(joined, "source_ref_key") do
            {:pass, "mounted both path and source_ref snapshots"}
          else
            {:fail, "missing expected snapshots: #{inspect(files)}"}
          end
        end)
      end)

      assert {:ok, verify_res} =
               VerificationRunner.run_verification(snap_task.id, snap_attempt.id)

      assert verify_res.passed? == true
      assert is_nil(Repo.get!(ResourceLock, "sandbox_slot").owner_attempt_id)

      # Early error (unregistered check name) MUST release sandbox_slot cleanly
      bad_task =
        insert_task!(Repo, run, rev, %{
          logical_key: "verify_unregistered_check",
          kind: "verify",
          check_name: "nonexistent_check"
        })

      {:ok, %{attempt: bad_attempt}} = Scheduler.claim_next_task(run.id)
      assert bad_attempt.task_id == bad_task.id
      assert Repo.get!(ResourceLock, "sandbox_slot").owner_attempt_id == bad_attempt.id

      assert {:error, {:unregistered_check, "nonexistent_check"}} =
               VerificationRunner.run_verification(bad_task.id, bad_attempt.id)

      assert is_nil(Repo.get!(ResourceLock, "sandbox_slot").owner_attempt_id)
      assert Repo.get!(Task, bad_task.id).status == "failed"
    end

    @tag :wal_db
    test "Reconciler recovers planned pre-dispatch connector_fetch once without deadlocking task",
         %{operator: operator, fixtures_dir: fixtures_dir} do
      with_wal_db(fn _repo_pid ->
        %{run: run, plan_rev: rev} = seed_project_and_run(Repo)
        task = insert_task!(Repo, run, rev, %{logical_key: "planned_fetch_task", status: "ready"})

        FakeAzureDevOps.put_fixture(
          "Demo",
          "Shop",
          "fixtures",
          @ext_sha,
          "/checkout/order.json",
          ~s({"planned_recovered": true})
        )

        {:ok, decision} =
          Approvals.create_request(%{
            run_id: run.id,
            task_id: task.id,
            decision_kind: "test_access_fetch",
            check_name: "checkout_regression",
            resource: ado_resource(),
            agent_rationale: "Crash before dispatch"
          })

        # Commit decision as approved_consumed + external_action as 'planned', simulating crash before dispatch
        {:ok, %{external_action: ext_action}} =
          Approvals.decide(
            operator,
            decision.id,
            :fetch_once,
            %{
              request_id: "planned-crash-req",
              expected_binding_digest: decision.request_binding_digest
            },
            execute_fetch: false
          )

        assert ext_action.status == "planned"
        assert FakeAzureDevOps.fetch_count() == 0
        assert Repo.get!(Task, task.id).status == "awaiting_approval"

        # Reconciler sees 'planned', checks receipt (:not_found), dispatches ONCE via execute_approved_fetch
        {:ok, summary} = Reconciler.reconcile_all(fixtures_dir: fixtures_dir)
        assert FakeAzureDevOps.fetch_count() == 1
        assert [{action_id, {:ok, fetched}}] = summary.reconciled_fetches
        assert action_id == ext_action.id
        assert fetched.external_action.status == "succeeded"

        # Task is unblocked and ready with fixture attached!
        reloaded = Repo.get!(Task, task.id)
        assert reloaded.status == "ready"
        assert [%{"external_action_id" => ^action_id}] = Jason.decode!(reloaded.input_refs_json)
      end)
    end
  end
end
