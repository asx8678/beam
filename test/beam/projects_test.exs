defmodule Beam.ProjectsTest do
  use Beam.DataCase, async: false

  alias Beam.{Auth, Events, Projects, Repo}
  alias Beam.Auth.{LocalSession, Operator, UnauthorizedError}
  alias Beam.Schemas.{PendingDecision, Project, Run, RunEvent, Validations}

  setup do
    original_state_dir = Application.get_env(:beam, :state_dir)

    tmp_state_dir =
      Path.join(
        System.tmp_dir!(),
        "beam_projects_auth_#{System.unique_integer([:positive, :monotonic])}"
      )

    Application.put_env(:beam, :state_dir, tmp_state_dir)
    {:ok, _} = LocalSession.ensure_initialized(tmp_state_dir)
    raw_token = LocalSession.read_operator_token(tmp_state_dir)
    {:ok, operator} = Auth.authenticate_token(raw_token)

    on_exit(fn ->
      Application.put_env(:beam, :state_dir, original_state_dir)
      File.rm_rf(tmp_state_dir)
    end)

    %{operator: operator, state_dir: tmp_state_dir}
  end

  defp valid_project_attrs(overrides \\ %{}) do
    Map.merge(
      %{
        name: "Checkout Service",
        repo_url: "https://github.com/acme/checkout-service.git",
        default_branch: "main",
        allowed_companion_repos_json: [
          "https://github.com/acme/shared-pricing.git",
          %{
            "name" => "infra-dns",
            "repo_url" => "https://dev.azure.com/Demo/Platform/_git/infra-dns"
          }
        ],
        named_checks_json: [
          %{
            "name" => "unit_tests",
            "command" => ["mix", "test"],
            "runner_profile" => "ex_sandbox_bwrap_offline",
            "preapproved_offline" => true,
            "timeout_sec" => 120
          }
        ],
        sandbox_profile_json: %{
          "profile" => "ex_sandbox_bwrap_offline",
          "timeout_sec" => 120,
          "max_memory_mb" => 2048,
          "max_pids" => 256
        },
        permitted_connectors_json: [
          %{
            "connector" => "azure_devops",
            "organization" => "Demo",
            "project" => "Shop",
            "repositories" => ["fixtures"]
          }
        ],
        risk_rules_json: %{
          "critical_paths" => ["priv/repo/migrations/**", "infra/alb/**"],
          "complex_paths" => ["lib/checkout/**"]
        },
        production_branch_patterns_json: ["main", "master", "prod/*", "release/*"]
      },
      overrides
    )
  end

  describe "server-authorized CRUD and policy validation" do
    test "creates, lists, fetches, updates, and deletes projects with valid operator", %{
      operator: op
    } do
      assert {:ok, %Project{} = proj} = Projects.create_project(valid_project_attrs(), op)
      assert proj.policy_version == 1
      assert proj.effort_fallback_policy == "block_and_ask"
      assert proj.pr_automation_reaches_prod == "unknown"

      assert [fetched] = Projects.list_projects()
      assert fetched.id == proj.id
      assert Projects.get_project(proj.id).id == proj.id
      assert Projects.get_project!(proj.id).id == proj.id
      assert Projects.get_project_by_name("Checkout Service").id == proj.id

      # Non-policy metadata update preserves policy_version
      assert {:ok, renamed} = Projects.update_project(proj, %{name: "Checkout Core"}, op)
      assert renamed.name == "Checkout Core"
      assert renamed.policy_version == 1

      # Policy-relevant update increments policy_version
      assert {:ok, updated} =
               Projects.update_project(
                 renamed,
                 %{pr_automation_reaches_prod: "no"},
                 op
               )

      assert updated.policy_version == 2

      # Delete succeeds when no runs exist
      assert {:ok, _deleted} = Projects.delete_project(updated, op)
      assert Projects.get_project(updated.id) == nil
    end

    test "policy edit bumps policy_version and proactively invalidates stale pending decisions",
         %{
           operator: op
         } do
      {:ok, proj} = Projects.create_project(valid_project_attrs(), op)
      now = Validations.utc_now_usec()
      sha = String.duplicate("a", 40)
      digest = String.duplicate("d", 64)

      run =
        %Run{}
        |> Run.changeset(%{
          project_id: proj.id,
          mode: "goal",
          goal: "Test policy invalidation",
          base_commit_sha: sha,
          head_commit_sha: sha,
          environment_digest: digest,
          status: "running",
          credit_limit_micros: 1_000_000,
          deadline_at: DateTime.add(now, 3600, :second),
          policy_version_snapshot: proj.policy_version
        })
        |> Repo.insert!()

      pending =
        %PendingDecision{}
        |> PendingDecision.changeset(%{
          run_id: run.id,
          decision_kind: "test_access_fetch",
          policy_outcome: "approval_needed",
          policy_version: 1,
          base_commit_sha: sha,
          candidate_commit_sha: sha,
          inputs_digest: digest,
          request_binding_digest: Validations.sha256_hex("binding-1"),
          action_type: "read_file",
          resource_canonical: %{path: "/order.json"},
          exact_operation: "Read /order.json",
          what_leaves_machine: "GET request",
          what_test_receives: "Fixture",
          agent_rationale: "Reproduce bug",
          status: "pending",
          expires_at: DateTime.add(now, 600, :second)
        })
        |> Repo.insert!()

      :ok = Phoenix.PubSub.subscribe(Beam.PubSub, Events.approvals_topic())
      :ok = Phoenix.PubSub.subscribe(Beam.PubSub, Events.run_topic(run.id))

      assert {:ok, bumped} =
               Projects.update_project(
                 proj,
                 %{
                   named_checks_json: [
                     %{
                       "name" => "unit_tests",
                       "command" => ["mix", "test", "--only", "checkout"],
                       "runner_profile" => "ex_sandbox_bwrap_offline",
                       "preapproved_offline" => true
                     }
                   ]
                 },
                 op
               )

      assert bumped.policy_version == 2
      assert Repo.get!(PendingDecision, pending.id).status == "invalidated"

      # Must emit decision_invalidated audit event AND broadcast :approvals_updated post-commit
      assert Repo.exists?(
               from e in RunEvent,
                 where:
                   e.run_id == ^run.id and e.event_type == "decision_invalidated" and
                     e.entity_id == ^pending.id
             )

      assert_receive {:approvals_updated,
                      %{run_id: r_id, event_type: "decision_invalidated", entity_id: d_id}},
                     1_000

      assert r_id == run.id
      assert d_id == pending.id

      # Delete is blocked when runs exist
      assert {:error, :project_has_runs} = Projects.delete_project(bumped, op)
    end

    @tag :wal_db
    test "concurrent policy updates compute policy_version inside BEGIN IMMEDIATE without lost updates",
         %{
           operator: op
         } do
      with_wal_db(fn repo_pid ->
        {:ok, proj} = Projects.create_project(valid_project_attrs(), op)
        assert proj.policy_version == 1

        tasks =
          for idx <- 1..4 do
            Task.async(fn ->
              Repo.put_dynamic_repo(repo_pid)

              Projects.update_project(
                proj,
                %{
                  named_checks_json: [
                    %{
                      "name" => "check_#{idx}",
                      "command" => ["mix", "test"],
                      "runner_profile" => "ex_sandbox_bwrap_offline",
                      "preapproved_offline" => true
                    }
                  ]
                },
                op,
                broadcast: false
              )
            end)
          end

        results = Task.await_many(tasks, 10_000)
        assert Enum.all?(results, &match?({:ok, %Project{}}, &1))

        versions = results |> Enum.map(fn {:ok, p} -> p.policy_version end) |> Enum.sort()
        assert versions == [2, 3, 4, 5]
        assert Projects.get_project!(proj.id).policy_version == 5
      end)
    end

    test "rejects unauthorized, nil, or revoked operators on every mutation", %{
      operator: op,
      state_dir: state_dir
    } do
      fake_op = %Operator{
        id: "local_owner",
        session_id: "fake-session",
        role: :local_owner,
        token_digest: String.duplicate("0", 64)
      }

      assert_raise UnauthorizedError, fn ->
        Projects.create_project(valid_project_attrs(), nil)
      end

      assert_raise UnauthorizedError, fn ->
        Projects.create_project(valid_project_attrs(), fake_op)
      end

      {:ok, proj} = Projects.create_project(valid_project_attrs(), op)

      # Rotate live operator.token -> prior operator is immediately revoked
      {:ok, _} = LocalSession.rotate_token(state_dir)

      assert_raise UnauthorizedError, fn ->
        Projects.update_project(proj, %{name: "Revoked Edit"}, op)
      end

      assert_raise UnauthorizedError, fn ->
        Projects.delete_project(proj, op)
      end
    end

    test "validates JSON configs deeply and rejects secrets, host/docker profiles, and duplicate checks",
         %{operator: op} do
      # Invalid JSON syntax
      assert {:error, cs} =
               Projects.create_project(valid_project_attrs(%{named_checks_json: "{broken"}), op)

      assert errors_on(cs)[:named_checks_json]

      # Duplicate check names
      assert {:error, cs} =
               Projects.create_project(
                 valid_project_attrs(%{
                   named_checks_json: [
                     %{"name" => "ci", "command" => "mix test"},
                     %{"name" => "ci", "command" => "mix test --slow"}
                   ]
                 }),
                 op
               )

      assert Enum.any?(errors_on(cs)[:named_checks_json], &(&1 =~ "duplicate check name"))

      # Host / docker sandbox profile forbidden
      assert {:error, cs} =
               Projects.create_project(
                 valid_project_attrs(%{sandbox_profile_json: %{"profile" => "host"}}),
                 op
               )

      assert Enum.any?(errors_on(cs)[:sandbox_profile_json], &(&1 =~ "prohibited"))

      assert {:error, cs} =
               Projects.create_project(
                 valid_project_attrs(%{
                   named_checks_json: [
                     %{"name" => "bad", "command" => "mix test", "runner_profile" => "docker"}
                   ]
                 }),
                 op
               )

      assert Enum.any?(errors_on(cs)[:named_checks_json], &(&1 =~ "disallowed runner_profile"))

      # Secrets inside permitted_connectors_json rejected
      assert {:error, cs} =
               Projects.create_project(
                 valid_project_attrs(%{
                   permitted_connectors_json: [
                     %{"connector" => "azure_devops", "pat" => "secret-pat-value"}
                   ]
                 }),
                 op
               )

      assert Enum.any?(
               errors_on(cs)[:permitted_connectors_json],
               &(&1 =~ "credentials or secrets")
             )
    end
  end

  describe "suggest_for_input/1 deterministic project matching" do
    test "matches primary PR URLs, companion repos, project names, and slugs", %{operator: op} do
      {:ok, checkout} = Projects.create_project(valid_project_attrs(), op)

      {:ok, billing} =
        Projects.create_project(
          valid_project_attrs(%{
            name: "Billing Ledger",
            repo_url: "https://dev.azure.com/Demo/Finance/_git/billing-ledger",
            allowed_companion_repos_json: []
          }),
          op
        )

      # GitHub PR URL matches primary repo_url
      assert {:ok, %{project: matched, reason: :repo_url_match, score: 100}} =
               Projects.suggest_for_input("https://github.com/acme/checkout-service/pull/248")

      assert matched.id == checkout.id

      # Azure DevOps PR URL matches billing repo_url
      assert {:ok, %{project: matched, reason: :repo_url_match}} =
               Projects.suggest_for_input(
                 "Review https://dev.azure.com/Demo/Finance/_git/billing-ledger/pullrequest/91"
               )

      assert matched.id == billing.id

      # Companion repo URL matches parent project
      assert {:ok, %{project: matched, reason: :companion_repo_match, score: 80}} =
               Projects.suggest_for_input("Check https://github.com/acme/shared-pricing/pull/17")

      assert matched.id == checkout.id

      # Goal mentioning project name
      assert {:ok, %{project: matched, reason: :name_match}} =
               Projects.suggest_for_input("Fix rounding bug in Billing Ledger reconciliation")

      assert matched.id == billing.id

      # Goal mentioning repo slug
      assert {:ok, %{project: matched, reason: :repo_slug_match}} =
               Projects.suggest_for_input("Investigate timeout in checkout-service workers")

      assert matched.id == checkout.id

      # Blank or unrelated input returns :none
      assert :none = Projects.suggest_for_input("")
      assert :none = Projects.suggest_for_input("   ")
      assert :none = Projects.suggest_for_input("Investigate unrelated mobile push notifications")
    end
  end
end
