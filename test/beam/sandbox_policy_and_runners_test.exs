defmodule Beam.SandboxPolicyAndRunnersTest do
  use ExUnit.Case, async: false

  alias Beam.Redactor
  alias Beam.Sandbox.{LinuxBackend, Manager, Policy, Runner}
  alias Beam.Sandbox.Policy.PolicyDecision
  alias Beam.Sandbox.Runner.{CapabilityReport, CleanupReceipt, RunResult, RunSpec}
  alias Beam.Sandbox.Runners.{BlockedLocal, FakeRunner, LinuxWorker}

  @base_sha "a81c2e70123456789abcdef0123456789abcdef0"
  @candidate_sha "b92d3f8123456789abcdef0123456789abcdef01"
  @ado_sha "7b4f0c20123456789abcdef0123456789abcdef0"
  @ado_sha256 "7b4f0c20123456789abcdef0123456789abcdef0123456789abcdef012345678"

  setup do
    FakeRunner.reset()

    project = %{
      id: "proj-1",
      name: "shop",
      policy_version: 3,
      named_checks: [
        %{
          "name" => "checkout_regression",
          "command" => ["mix", "test", "test/checkout_test.exs"],
          "runner_profile" => "ex_sandbox_bwrap_offline",
          "preapproved_offline" => true,
          "limits" => %{
            "wall_timeout_sec" => 90,
            "cpu_millicores" => 2000,
            "memory_mb" => 1024,
            "max_pids" => 128,
            "max_output_bytes" => 65_536
          }
        },
        %{
          "name" => "unapproved_offline_check",
          "command" => ["mix", "test"],
          "runner_profile" => "ex_sandbox_bwrap_offline",
          "preapproved_offline" => false
        }
      ],
      permitted_connectors: [
        %{
          "connector" => "azure_devops",
          "enabled" => true,
          "scope" => "read_only",
          "organization" => "Demo",
          "project" => "Shop",
          "repository" => "fixtures",
          "allowed_paths" => ["/checkout/"]
        }
      ],
      sandbox_profile: %{
        "profile" => "ex_sandbox_bwrap_offline",
        "max_limits" => %{
          "wall_timeout_sec" => 300,
          "cpu_millicores" => 4000,
          "memory_mb" => 4096,
          "max_pids" => 512,
          "max_output_bytes" => 262_144
        }
      }
    }

    healthy_caps = %CapabilityReport{
      runner: FakeRunner,
      available?: true,
      status: :ok,
      profile: "ex_sandbox_bwrap_offline",
      host_os: "unix/linux",
      host_fallback_allowed: false,
      docker_excluded: true,
      bwrap_version: "bubblewrap 0.9.0",
      ex_sandbox_version: "1.6.0",
      userns_ok: true,
      netns_ok: true,
      cgroup_v2_ok: true,
      environment_digest: String.duplicate("e", 64),
      checked_at: DateTime.utc_now()
    }

    policy_ctx = %{
      project: project,
      runner_capabilities: healthy_caps,
      run_id: "run-248",
      task_id: "task-1",
      attempt_id: "att-1",
      base_commit_sha: @base_sha,
      candidate_commit_sha: @candidate_sha
    }

    {:ok, project: project, healthy_caps: healthy_caps, policy_ctx: policy_ctx}
  end

  # ---------------------------------------------------------------------------
  # 1. Policy Engine: :automatic, :approval_needed, :blocked & Binding Digests
  # ---------------------------------------------------------------------------

  describe "Beam.Sandbox.Policy" do
    test "classifies registered preapproved offline check as :automatic with enforced limits", %{
      policy_ctx: ctx
    } do
      request = %{
        check_name: "checkout_regression",
        candidate_commit_sha: @candidate_sha,
        source_path: "/tmp/pinned_src",
        deps_path: "/tmp/pinned_deps",
        pinned_inputs: [%{"name" => "order.json", "sha256" => String.duplicate("a", 64)}]
      }

      assert {:automatic, %PolicyDecision{} = decision} = Policy.evaluate(request, ctx)
      assert decision.outcome == :automatic
      assert decision.profile == "ex_sandbox_bwrap_offline"
      assert decision.policy_rule == :preapproved_offline_profile
      assert decision.policy_version == 3
      assert decision.candidate_commit_sha == @candidate_sha
      assert String.length(decision.binding_digest) == 64

      spec = decision.sandbox_spec
      assert spec.profile == "ex_sandbox_bwrap_offline"
      assert spec.network == :none
      assert spec.writable_workspace == :disposable_ephemeral
      assert spec.env_clear == true
      assert spec.limits.wall_timeout_sec == 90
      assert spec.limits.memory_mb == 1024
      assert :host_secrets in spec.excluded_host_surfaces
      assert :user_home_dirs in spec.excluded_host_surfaces
      assert :service_sockets in spec.excluded_host_surfaces
      assert :external_network in spec.excluded_host_surfaces
    end

    test "classifies permitted read-only Azure DevOps single-file fetch as :approval_needed with server-authored fields and clamped TTL",
         %{policy_ctx: ctx} do
      fixed_now = ~U[2026-12-17 18:00:00Z]
      ctx = Map.put(ctx, :now, fixed_now)

      agent_rationale =
        "The sample order needed to reproduce the failure is missing from the checkout repository."

      request = %{
        check_name: "checkout_regression",
        operation: "read_file",
        # Agent attempts an excessive TTL (3600s) — policy must cap to 900s
        ttl_sec: 3600,
        agent_rationale: agent_rationale,
        resource: %{
          connector: "azure_devops",
          organization: "Demo",
          project: "Shop",
          repository: "fixtures",
          commit_sha: @ado_sha,
          path: "/checkout/order.json"
        }
      }

      assert {:approval_needed, %PolicyDecision{} = decision} = Policy.evaluate(request, ctx)
      assert decision.outcome == :approval_needed
      assert decision.decision_kind == :test_access_fetch
      assert decision.policy_rule == :permitted_readonly_connector_exception
      assert decision.target_revision_sha == @ado_sha
      assert String.length(decision.binding_digest) == 64
      assert decision.ttl_sec == 900
      assert decision.expires_at == DateTime.add(fixed_now, 900, :second)

      # Server-authored fields match beam_web_plan.md Section 6 and never embed untrusted rationale
      assert decision.exact_operation =~ "/checkout/order.json"
      assert decision.exact_operation =~ "Demo"
      assert decision.exact_operation =~ "Shop"
      assert decision.exact_operation =~ "fixtures"
      assert decision.exact_operation =~ "7b4f0c2"
      assert decision.exact_operation =~ @ado_sha
      refute decision.exact_operation =~ "sample order"

      assert decision.what_leaves_machine =~
               "organization, project, repository, revision and file path"

      assert decision.what_leaves_machine =~ "No test logs or source code are uploaded"

      assert decision.what_test_receives ==
               "One read-only fixture. No token, repository access or external connection."

      assert decision.agent_rationale == agent_rationale

      # Also accepts 64-char SHA-256 commit IDs and defaults TTL to 300s (clamping <30s to 30s)
      req_default_ttl =
        request
        |> Map.delete(:ttl_sec)
        |> put_in([:resource, :commit_sha], @ado_sha256)

      assert {:approval_needed, dec_default} = Policy.evaluate(req_default_ttl, ctx)
      assert dec_default.ttl_sec == 300
      assert dec_default.expires_at == DateTime.add(fixed_now, 300, :second)
      assert dec_default.target_revision_sha == @ado_sha256

      req_min_ttl = Map.put(request, :ttl_sec, 5)
      assert {:approval_needed, dec_min} = Policy.evaluate(req_min_ttl, ctx)
      assert dec_min.ttl_sec == 30
    end

    test "unconditionally blocks production, destructive, internet, direct credentials, Docker, unregistered checks, mutable refs, and missing isolation",
         %{policy_ctx: ctx} do
      cases = [
        {%{check_name: "checkout_regression", production_access: true},
         :production_access_prohibited},
        {%{check_name: "checkout_regression", target_env: "production"},
         :production_access_prohibited},
        {%{check_name: "checkout_regression", database_url: "postgres://prod-db.internal/shop"},
         :production_access_prohibited},
        {%{check_name: "checkout_regression", operation: "delete"},
         :destructive_action_prohibited},
        {%{check_name: "checkout_regression", destructive: true}, :destructive_action_prohibited},
        {%{check_name: "checkout_regression", allow_internet: true},
         :unrestricted_internet_prohibited},
        {%{check_name: "checkout_regression", network: :open}, :unrestricted_internet_prohibited},
        {%{check_name: "checkout_regression", egress_urls: ["https://example.com"]},
         :unrestricted_internet_prohibited},
        {%{check_name: "checkout_regression", direct_credentials: true},
         :direct_credentials_or_host_secrets_prohibited},
        {%{check_name: "checkout_regression", mounts: ["~/.ssh"]},
         :direct_credentials_or_host_secrets_prohibited},
        {%{check_name: "checkout_regression", env: %{"AZURE_DEVOPS_PAT" => "secret"}},
         :direct_credentials_or_host_secrets_prohibited},
        {%{check_name: "checkout_regression", runner_profile: "docker"}, :docker_excluded},
        {%{check_name: "unknown_ad_hoc_check"}, :unregistered_check},
        {%{check_name: "checkout_regression", ad_hoc_command: ["sh", "-c", "id"]},
         :unregistered_check},
        {%{check_name: "checkout_regression", limits: %{memory_mb: 64_000}},
         :resource_limits_exceeded},
        {%{
           check_name: "checkout_regression",
           operation: "read_file",
           resource: %{
             connector: "azure_devops",
             organization: "Demo",
             project: "Shop",
             repository: "fixtures",
             commit_sha: "main",
             path: "/checkout/order.json"
           }
         }, :mutable_external_ref_prohibited},
        {%{
           check_name: "checkout_regression",
           operation: "read_file",
           resource: %{
             connector: "azure_devops",
             organization: "Demo",
             project: "Shop",
             repository: "fixtures",
             commit_sha: "7b4f0c2",
             path: "/checkout/order.json"
           }
         }, :mutable_external_ref_prohibited},
        {%{
           check_name: "checkout_regression",
           operation: "read_file",
           resource: %{
             connector: "azure_devops",
             organization: "OtherOrg",
             project: "Shop",
             repository: "fixtures",
             commit_sha: @ado_sha,
             path: "/checkout/order.json"
           }
         }, :connector_not_permitted}
      ]

      for {req, expected_rule} <- cases do
        assert {:blocked, %PolicyDecision{} = dec} = Policy.evaluate(req, ctx)
        assert dec.outcome == :blocked
        assert dec.policy_rule == expected_rule
        assert dec.overridable == false
        assert is_binary(dec.reason) and byte_size(dec.reason) > 0
        assert is_binary(dec.remediation) and byte_size(dec.remediation) > 0
      end

      # Missing Linux isolation (e.g. BlockedLocal on macOS) blocks with concrete remediation
      {:ok, blocked_caps} = BlockedLocal.capabilities([])
      ctx_blocked = Map.put(ctx, :runner_capabilities, blocked_caps)

      assert {:blocked, %PolicyDecision{} = dec} =
               Policy.evaluate(%{check_name: "checkout_regression"}, ctx_blocked)

      assert dec.policy_rule == :missing_linux_isolation
      assert dec.overridable == false
      assert dec.remediation =~ "Linux worker"
    end

    test "compute_composite_binding_digest/1 is deterministic and sensitive to drift in every field" do
      base_params = %{
        commit_sha: @candidate_sha,
        inputs_digest: String.duplicate("1", 64),
        check_digest: String.duplicate("2", 64),
        environment_digest: String.duplicate("3", 64),
        policy_version: 1,
        frozen_reproducer_digest: String.duplicate("4", 64)
      }

      digest1 = Policy.compute_composite_binding_digest(base_params)
      assert String.length(digest1) == 64

      # Equivalent string-keyed map with uppercase SHA produces identical digest
      string_keyed = %{
        "policy_version" => 1,
        "environment_digest" => String.duplicate("3", 64),
        "frozen_reproducer_digest" => String.duplicate("4", 64),
        "check_digest" => String.duplicate("2", 64),
        "inputs_digest" => String.duplicate("1", 64),
        "commit_sha" => String.upcase(@candidate_sha)
      }

      assert Policy.compute_composite_binding_digest(string_keyed) == digest1

      # Drift in ANY single component changes the composite binding digest
      refute Policy.compute_composite_binding_digest(%{base_params | commit_sha: @base_sha}) ==
               digest1

      refute Policy.compute_composite_binding_digest(%{
               base_params
               | inputs_digest: String.duplicate("9", 64)
             }) == digest1

      refute Policy.compute_composite_binding_digest(%{
               base_params
               | check_digest: String.duplicate("9", 64)
             }) == digest1

      refute Policy.compute_composite_binding_digest(%{
               base_params
               | environment_digest: String.duplicate("9", 64)
             }) == digest1

      refute Policy.compute_composite_binding_digest(%{base_params | policy_version: 2}) ==
               digest1

      refute Policy.compute_composite_binding_digest(%{
               base_params
               | frozen_reproducer_digest: String.duplicate("9", 64)
             }) == digest1
    end

    test "blocks host secrets & symlink escapes across source_path/deps_path/fixtures/pinned_inputs, enforces mandatory fixture sha256, server-side digests/policy_version, and allowed_paths / boundary",
         %{policy_ctx: ctx} do
      tmp_dir =
        Path.join(
          System.tmp_dir!(),
          "beam_pol_sec_#{System.unique_integer([:positive, :monotonic])}"
        )

      File.mkdir_p!(tmp_dir)
      on_exit(fn -> File.rm_rf(tmp_dir) end)

      evil_link = Path.join(tmp_dir, "evil_shadow_link")
      File.ln_s!("/etc/shadow", evil_link)
      valid_fixture = Path.join(tmp_dir, "valid.json")
      File.write!(valid_fixture, ~s({"ok":true}))
      valid_sha = :crypto.hash(:sha256, ~s({"ok":true})) |> Base.encode16(case: :lower)

      # 1. Host secret / outside-allowlist paths in source_path, deps_path, fixtures, pinned_inputs
      for bad_req <- [
            %{check_name: "checkout_regression", source_path: "/etc/passwd"},
            %{check_name: "checkout_regression", deps_path: "~/.ssh"},
            %{check_name: "checkout_regression", source_path: evil_link},
            %{
              check_name: "checkout_regression",
              fixtures: [
                %{host_path: evil_link, mount_as: "/work/fixtures/x.json", sha256: valid_sha}
              ]
            },
            %{
              check_name: "checkout_regression",
              pinned_inputs: [%{host_path: "/etc/sudoers", sha256: valid_sha}]
            }
          ] do
        assert {:blocked,
                %PolicyDecision{policy_rule: :direct_credentials_or_host_secrets_prohibited}} =
                 Policy.evaluate(bad_req, ctx)
      end

      # 2. Missing fixture sha256 is blocked
      assert {:blocked, %PolicyDecision{policy_rule: :missing_fixture_sha256}} =
               Policy.evaluate(
                 %{
                   check_name: "checkout_regression",
                   fixtures: [%{host_path: valid_fixture, mount_as: "/work/fixtures/valid.json"}]
                 },
                 ctx
               )

      # 3. Caller cannot spoof inputs_digest or policy_version
      spoofed_inputs_digest = String.duplicate("f", 64)

      assert {:automatic, %PolicyDecision{} = dec} =
               Policy.evaluate(
                 %{
                   check_name: "checkout_regression",
                   policy_version: 999,
                   inputs_digest: spoofed_inputs_digest,
                   fixtures: [
                     %{
                       host_path: valid_fixture,
                       mount_as: "/work/fixtures/valid.json",
                       sha256: valid_sha
                     }
                   ]
                 },
                 ctx
               )

      assert dec.policy_version == 3
      refute dec.inputs_digest == spoofed_inputs_digest

      # 4. allowed_paths enforces `/` boundary ("/checkout" must NOT match "/checkout-prod/secret.json")
      prefix_project =
        put_in(ctx.project, [:permitted_connectors], [
          %{
            "connector" => "azure_devops",
            "enabled" => true,
            "scope" => "read_only",
            "organization" => "Demo",
            "project" => "Shop",
            "repository" => "fixtures",
            "allowed_paths" => ["/checkout"]
          }
        ])

      prefix_ctx = %{ctx | project: prefix_project}

      assert {:blocked, %PolicyDecision{policy_rule: :connector_not_permitted}} =
               Policy.evaluate(
                 %{
                   check_name: "checkout_regression",
                   operation: "read_file",
                   resource: %{
                     connector: "azure_devops",
                     organization: "Demo",
                     project: "Shop",
                     repository: "fixtures",
                     commit_sha: @ado_sha,
                     path: "/checkout-prod/secret.json"
                   }
                 },
                 prefix_ctx
               )

      assert {:approval_needed, _} =
               Policy.evaluate(
                 %{
                   check_name: "checkout_regression",
                   operation: "read_file",
                   resource: %{
                     connector: "azure_devops",
                     organization: "Demo",
                     project: "Shop",
                     repository: "fixtures",
                     commit_sha: @ado_sha,
                     path: "/checkout/order.json"
                   }
                 },
                 prefix_ctx
               )
    end
  end

  # ---------------------------------------------------------------------------
  # 2. BlockedLocal Fail-Closed Zero-Execution Guarantees
  # ---------------------------------------------------------------------------

  describe "Beam.Sandbox.Runners.BlockedLocal" do
    test "always fails closed with :linux_isolation_unavailable and executes zero host commands" do
      sentinel =
        Path.join(
          System.tmp_dir!(),
          "blocked_local_sentinel_#{System.unique_integer([:positive, :monotonic])}"
        )

      spec = %RunSpec{
        execution_id: "blocked-exec-1",
        check_name: "checkout_regression",
        command: {"/bin/sh", ["-c", "touch #{sentinel}"]},
        commit_sha: @candidate_sha
      }

      assert {:ok, %CapabilityReport{} = rep} = BlockedLocal.capabilities([])
      assert rep.available? == false
      assert rep.status == :blocked
      assert rep.reason == :linux_isolation_unavailable
      assert rep.host_fallback_allowed == false
      assert rep.docker_excluded == true

      assert {:error, :linux_isolation_unavailable} = BlockedLocal.preflight([])
      assert {:error, :linux_isolation_unavailable} = BlockedLocal.run_check(spec, [])
      assert {:error, :linux_isolation_unavailable} = BlockedLocal.cancel("blocked-exec-1", [])

      assert {:ok, %CleanupReceipt{cleaned?: true}} =
               BlockedLocal.verify_cleanup("blocked-exec-1", [])

      # Confirm ZERO host commands were executed
      refute File.exists?(sentinel)

      # Runner adapter dispatch honours per-call override and defaults cleanly
      assert Runner.adapter(runner: BlockedLocal) == BlockedLocal
      assert {:error, :linux_isolation_unavailable} = Runner.run_check(spec, runner: BlockedLocal)

      assert {:ok, %CapabilityReport{runner: FakeRunner, available?: true}} =
               Runner.capabilities(runner: FakeRunner)
    end
  end

  # ---------------------------------------------------------------------------
  # 3. Sandbox.Manager Concurrency, Timeout, Cancel, Cleanup, and Redaction
  # ---------------------------------------------------------------------------

  describe "Beam.Sandbox.Manager" do
    setup do
      {:ok, manager} = Manager.start_link(name: nil, runner: FakeRunner)
      {:ok, manager: manager}
    end

    test "enforces max 1 active sandbox concurrently across parallel callers and supports wait: false",
         %{manager: manager} do
      parent = self()

      FakeRunner.script_outcome("slow_check", fn spec ->
        send(parent, {:runner_started, spec.execution_id, self()})

        receive do
          :finish_check -> %{status: :passed, exit_code: 0, stdout: "done"}
        after
          5_000 -> %{status: :failed, exit_code: 1, stderr: "timed out waiting for test sync"}
        end
      end)

      specs =
        for i <- 1..3 do
          %RunSpec{
            execution_id: "serial-#{i}",
            check_name: "slow_check",
            command: {"mix", ["test"]},
            commit_sha: @candidate_sha
          }
        end

      tasks =
        Enum.map(specs, fn s ->
          Task.async(fn -> Manager.execute(s, server: manager, policy_evaluated: true) end)
        end)

      # Deterministically wait for the first job to occupy the active slot
      assert_receive {:runner_started, _exec1, pid1}, 2_000

      busy_spec = %RunSpec{
        execution_id: "nonblock",
        check_name: "slow_check",
        command: {"mix", ["test"]}
      }

      assert {:error, :sandbox_slot_busy} =
               Manager.execute(busy_spec, server: manager, wait: false, policy_evaluated: true)

      send(pid1, :finish_check)
      assert_receive {:runner_started, _exec2, pid2}, 2_000
      send(pid2, :finish_check)
      assert_receive {:runner_started, _exec3, pid3}, 2_000
      send(pid3, :finish_check)

      results = Task.await_many(tasks, 5_000)

      for {:ok, %RunResult{} = res} <- results do
        assert res.status == :passed
        assert res.cleanup_receipt.cleaned? == true
      end

      assert FakeRunner.stats().peak_concurrent == 1
      assert FakeRunner.stats().active_count == 0
      assert Manager.status(manager).peak_concurrent == 1
      assert Manager.status(manager).busy? == false
    end

    test "enforces wall-clock timeout and guarantees verify_cleanup/2 receipt", %{
      manager: manager
    } do
      FakeRunner.script_outcome("hang_check", :hang)

      spec = %RunSpec{
        execution_id: "timeout-exec-1",
        check_name: "hang_check",
        command: {"mix", ["test"]},
        commit_sha: @candidate_sha
      }

      assert {:ok, %RunResult{} = res} =
               Manager.execute(spec,
                 server: manager,
                 policy_evaluated: true,
                 timeout_ms: 60,
                 cancel_grace_ms: 50
               )

      assert res.status == :timed_out
      assert res.reason == :timed_out
      assert %CleanupReceipt{cleaned?: true, execution_id: "timeout-exec-1"} = res.cleanup_receipt
      assert Manager.status(manager).busy? == false
    end

    test "cancels active execution cleanly and confirms cleanup receipt", %{manager: manager} do
      parent = self()

      FakeRunner.script_outcome("cancel_check", fn spec ->
        send(parent, {:cancel_target_running, spec.execution_id})
        :hang
      end)

      spec = %RunSpec{
        execution_id: "cancel-exec-1",
        check_name: "cancel_check",
        command: {"mix", ["test"]},
        commit_sha: @candidate_sha
      }

      task =
        Task.async(fn ->
          Manager.execute(spec, server: manager, policy_evaluated: true, timeout_ms: 5_000)
        end)

      assert_receive {:cancel_target_running, "cancel-exec-1"}, 2_000

      assert Manager.status(manager).active_execution_id == "cancel-exec-1"
      assert :ok = Manager.cancel("cancel-exec-1", server: manager, await_cleanup: true)

      assert {:ok, %RunResult{} = res} = Task.await(task, 5_000)
      assert res.status == :cancelled
      assert %CleanupReceipt{cleaned?: true, execution_id: "cancel-exec-1"} = res.cleanup_receipt
    end

    test "redacts registered secrets and truncates oversized stdout/stderr via Redactor", %{
      manager: manager
    } do
      secret = "super_secret_sandbox_leak_token_987654"
      Redactor.register_secret(secret)

      on_exit(fn -> Redactor.unregister_secret(secret) end)

      FakeRunner.script_outcome("noisy_check", %{
        status: :failed,
        exit_code: 1,
        stdout: "prefix #{secret}\n" <> String.duplicate("A", 300),
        stderr: "Authorization: Bearer abcdef1234567890\n" <> String.duplicate("B", 300)
      })

      spec = %RunSpec{
        execution_id: "redact-exec-1",
        check_name: "noisy_check",
        command: {"mix", ["test"]},
        commit_sha: @candidate_sha,
        limits: %{wall_timeout_sec: 30, max_output_bytes: 80}
      }

      assert {:ok, %RunResult{} = res} =
               Manager.execute(spec, server: manager, policy_evaluated: true)

      assert res.status == :failed
      assert res.stdout_truncated == true
      assert res.stderr_truncated == true
      assert byte_size(res.stdout) <= 80
      assert byte_size(res.stderr) <= 80
      refute res.stdout =~ secret
      refute res.stderr =~ "abcdef1234567890"
      assert res.stdout =~ "[REDACTED]"
      assert res.stderr =~ "[REDACTED]"
    end

    test "enters degraded fail-closed state on cleanup failure and blocks subsequent runs until cleared",
         %{manager: manager} do
      FakeRunner.inject_cleanup_failure(:next, :residual_cgroup_pid)

      spec1 = %RunSpec{
        execution_id: "dirty-1",
        check_name: "ok_check",
        command: {"mix", ["test"]}
      }

      assert {:ok, %RunResult{cleanup_receipt: %CleanupReceipt{cleaned?: false}}} =
               Manager.execute(spec1, server: manager, policy_evaluated: true)

      assert Manager.status(manager).degraded? == true

      spec2 = %RunSpec{
        execution_id: "blocked-after-dirty",
        check_name: "ok_check",
        command: {"mix", ["test"]}
      }

      assert {:error, {:sandbox_degraded_cleanup_failed, :residual_cgroup_pid}} =
               Manager.execute(spec2, server: manager, policy_evaluated: true)

      assert :ok = Manager.clear_degraded(manager)

      assert {:ok, %RunResult{status: :passed, cleanup_receipt: %CleanupReceipt{cleaned?: true}}} =
               Manager.execute(spec2, server: manager, policy_evaluated: true)
    end

    test "gates raw RunSpec through Policy fail-closed, refuses BlockedLocal, and cleans up on Manager terminate/2",
         %{
           manager: manager,
           policy_ctx: ctx
         } do
      # Raw %RunSpec{} WITHOUT policy_context or policy_evaluated: true MUST be gated through Policy
      raw_spec = %RunSpec{
        execution_id: "raw-bypass-1",
        check_name: "unregistered_check",
        command: {"mix", ["test"]}
      }

      assert {:blocked, %PolicyDecision{policy_rule: :unregistered_check}} =
               Manager.execute(raw_spec, server: manager)

      # Invalid execution_id traversal rejected immediately
      bad_id_spec = %RunSpec{
        execution_id: "..",
        check_name: "checkout_regression",
        command: {"mix", ["test"]}
      }

      assert {:error, :invalid_execution_id} =
               Manager.execute(bad_id_spec, server: manager, policy_evaluated: true)

      assert {:blocked, %PolicyDecision{policy_rule: :production_access_prohibited}} =
               Manager.execute(
                 %{check_name: "checkout_regression", production_access: true},
                 server: manager,
                 policy_context: ctx
               )

      assert {:ok, %RunResult{status: :passed}} =
               Manager.execute(
                 %{check_name: "checkout_regression", candidate_commit_sha: @candidate_sha},
                 server: manager,
                 policy_context: ctx
               )

      spec = %RunSpec{
        execution_id: "blk-1",
        check_name: "checkout_regression",
        command: {"mix", ["test"]}
      }

      assert {:error, {:isolation_unavailable, :linux_isolation_unavailable}} =
               Manager.execute(spec,
                 server: manager,
                 runner: BlockedLocal,
                 policy_evaluated: true
               )

      # Manager terminate/2 cancels active runner, kills worker, and replies :sandbox_manager_terminated to queued callers
      {:ok, term_mgr} = Manager.start_link(name: nil, runner: FakeRunner)

      on_exit(fn ->
        if Process.alive?(term_mgr) do
          try do
            GenServer.stop(term_mgr, :normal)
          catch
            :exit, _ -> :ok
          end
        end
      end)

      parent = self()

      FakeRunner.script_outcome("term_hang", fn s ->
        send(parent, {:term_started, s.execution_id})
        :hang
      end)

      t_active =
        Task.async(fn ->
          Manager.execute(
            %RunSpec{
              execution_id: "term-active",
              check_name: "term_hang",
              command: {"mix", ["test"]}
            },
            server: term_mgr,
            policy_evaluated: true
          )
        end)

      assert_receive {:term_started, "term-active"}, 2_000

      t_queued =
        Task.async(fn ->
          Manager.execute(
            %RunSpec{
              execution_id: "term-queued",
              check_name: "term_hang",
              command: {"mix", ["test"]}
            },
            server: term_mgr,
            policy_evaluated: true
          )
        end)

      # Ensure queued caller is enqueued in Manager before stopping
      wait_for_queue_len!(term_mgr, 1, 2_000)

      Process.unlink(term_mgr)
      GenServer.stop(term_mgr, :shutdown)
      assert {:error, :sandbox_manager_terminated} = Task.await(t_active, 2_000)
      assert {:error, :sandbox_manager_terminated} = Task.await(t_queued, 2_000)
    end

    test "runs capability probes off handle_call so status and cancel are never blocked by slow preflight",
         %{manager: manager} do
      parent = self()

      probe_task =
        Task.async(fn ->
          Manager.execute(
            %RunSpec{execution_id: "slow-probe-1", check_name: "ok", command: {"mix", ["test"]}},
            server: manager,
            runner: __MODULE__.SlowProbeRunner,
            policy_evaluated: true,
            test_pid: parent
          )
        end)

      assert_receive {:slow_probe_started, probe_pid}, 2_000

      # Manager.status/1 MUST reply immediately while SlowProbeRunner.capabilities/1 is still blocked!
      status = Manager.status(manager)
      assert status.busy? == false

      send(probe_pid, :release_probe)
      assert {:ok, %RunResult{status: :passed}} = Task.await(probe_task, 2_000)
    end

    test "FakeRunner.evaluate_disposable_fixtures evaluates baseline FAIL vs candidate PASS safely on disposable tmp files" do
      tmp_dir =
        Path.join(
          System.tmp_dir!(),
          "fake_repro_#{System.unique_integer([:positive, :monotonic])}"
        )

      File.mkdir_p!(tmp_dir)
      on_exit(fn -> File.rm_rf(tmp_dir) end)

      fixture_file = Path.join(tmp_dir, "order.json")
      File.write!(fixture_file, ~s({"subtotal_cents": 1000, "discount_pct": 10}))

      FakeRunner.script_outcome("repro_check", fn spec ->
        FakeRunner.evaluate_disposable_fixtures(spec, fn files ->
          decoded = Jason.decode!(files["/work/fixtures/order.json"])
          expected = 900

          actual =
            if spec.commit_sha == @base_sha do
              decoded["subtotal_cents"] -
                div(decoded["subtotal_cents"] * decoded["discount_pct"], 100) - 1
            else
              decoded["subtotal_cents"] -
                div(decoded["subtotal_cents"] * decoded["discount_pct"], 100)
            end

          if actual == expected,
            do: {:pass, "PASS: 900"},
            else: {:fail, "FAIL: expected 900, got #{actual}"}
        end)
      end)

      base_spec = %RunSpec{
        check_name: "repro_check",
        commit_sha: @base_sha,
        fixtures: [%{host_path: fixture_file, mount_as: "/work/fixtures/order.json"}]
      }

      cand_spec = %{base_spec | commit_sha: @candidate_sha}

      assert {:ok, %RunResult{status: :failed, stderr: "FAIL: expected 900, got 899"}} =
               FakeRunner.run_check(base_spec)

      assert {:ok, %RunResult{status: :passed, stdout: "PASS: 900"}} =
               FakeRunner.run_check(cand_spec)
    end
  end

  # ---------------------------------------------------------------------------
  # 4. LinuxBackend & LinuxWorker Preflight / Envelope / Boundary Tests
  # ---------------------------------------------------------------------------

  describe "LinuxBackend and LinuxWorker unit contracts" do
    test "LinuxBackend refuses non-Linux host, Docker, and any partial confinement failure" do
      assert {:ok, %CapabilityReport{available?: false, reason: :not_linux_host}} =
               LinuxBackend.capabilities(os_type: {:unix, :darwin})

      assert {:ok, %CapabilityReport{available?: false, reason: :docker_explicitly_excluded}} =
               LinuxBackend.capabilities(os_type: {:unix, :linux}, mechanism: :docker)

      ok_ex_caps = fn ->
        [
          %ExSandbox.Capability{name: :filesystem_confinement, available?: true},
          %ExSandbox.Capability{name: :resource_limits, available?: true},
          %ExSandbox.Capability{name: :memory_cap, available?: true},
          %ExSandbox.Capability{name: :cpu_cap, available?: true}
        ]
      end

      all_ok_cmd = fn
        "/usr/bin/bwrap", ["--version"], _ -> {"bubblewrap 0.9.0\n", 0}
        "/usr/bin/bwrap", _args, _ -> {"", 0}
        "/usr/bin/systemd-run", _args, _ -> {"", 0}
      end

      base_opts = [
        os_type: {:unix, :linux},
        find_executable: fn
          "bwrap" -> "/usr/bin/bwrap"
          "systemd-run" -> "/usr/bin/systemd-run"
          _ -> nil
        end,
        file_exists?: fn _ -> true end,
        cmd_runner: all_ok_cmd,
        ex_sandbox_capabilities_fn: ok_ex_caps,
        hardening_tier_fn: fn -> "LSM: apparmor, seccomp mode 2; network layer enforceable" end
      ]

      assert {:ok,
              %CapabilityReport{
                available?: true,
                status: :ok,
                userns_ok: true,
                netns_ok: true,
                cgroup_v2_ok: true
              }} =
               LinuxBackend.capabilities(base_opts)

      # Partial confinement: cgroup v2 missing -> MUST refuse
      assert {:ok,
              %CapabilityReport{
                available?: false,
                status: :blocked,
                reason: :cgroup_v2_unavailable
              }} =
               LinuxBackend.capabilities(Keyword.put(base_opts, :file_exists?, fn _ -> false end))

      # Partial confinement: netns probe fails -> MUST refuse
      netns_fail_cmd = fn
        "/usr/bin/bwrap", ["--version"], _ -> {"bubblewrap 0.9.0\n", 0}
        "/usr/bin/bwrap", args, _ -> if Enum.member?(args, "/bin/sh"), do: {"", 1}, else: {"", 0}
        "/usr/bin/systemd-run", _args, _ -> {"", 0}
      end

      assert {:ok,
              %CapabilityReport{available?: false, status: :blocked, reason: :netns_unavailable}} =
               LinuxBackend.capabilities(Keyword.put(base_opts, :cmd_runner, netns_fail_cmd))

      # Partial confinement: ExSandbox reports missing :resource_limits -> MUST refuse
      missing_ex_caps = fn ->
        [
          %ExSandbox.Capability{name: :filesystem_confinement, available?: true},
          %ExSandbox.Capability{name: :resource_limits, available?: false, detail: "no scope"}
        ]
      end

      assert {:ok,
              %CapabilityReport{
                available?: false,
                reason: {:ex_sandbox_capabilities_unavailable, _}
              }} =
               LinuxBackend.capabilities(
                 Keyword.put(base_opts, :ex_sandbox_capabilities_fn, missing_ex_caps)
               )
    end

    test "LinuxBackend builds hardened systemd-run + bwrap argv with ro mounts and clearenv" do
      fixture_sha = String.duplicate("a", 64)

      spec = %RunSpec{
        execution_id: "exec-42",
        check_name: "checkout_regression",
        command: {"mix", ["test", "--no-deps-check"]},
        source_path: "/srv/pinned/src",
        deps_path: "/srv/pinned/deps",
        fixtures: [
          %{
            host_path: "/srv/fixtures/abc",
            mount_as: "/work/fixtures/order.json",
            sha256: fixture_sha
          }
        ],
        env: [{"MIX_ENV", "test"}, {"AZURE_DEVOPS_PAT", "must_be_dropped"}],
        limits: %{wall_timeout_sec: 90, cpu_millicores: 2000, memory_mb: 1024, max_pids: 128}
      }

      paths = %{
        work_dir: "/var/tmp/beam_runs/exec-42",
        tmp_dir: "/var/tmp/beam_runs/exec-42/tmp",
        home_dir: "/var/tmp/beam_runs/exec-42/home"
      }

      assert {:ok, cmd_spec} =
               LinuxBackend.build_execution_command(spec, paths,
                 file_exists?: fn p -> p in ["/usr", "/bin", "/lib"] end,
                 allowed_host_roots: ["/srv/pinned", "/srv/fixtures"]
               )

      assert cmd_spec.cmd == "/usr/bin/systemd-run"
      args = cmd_spec.args
      assert "--user" in args
      assert "--scope" in args
      assert "MemoryMax=1024M" in args
      assert "MemorySwapMax=0" in args
      assert "CPUQuota=200%" in args
      assert "TasksMax=128" in args
      assert "KillMode=control-group" in args
      assert "--unshare-all" in args
      assert "--unshare-net" in args
      assert "--die-with-parent" in args
      assert "--new-session" in args
      assert "--clearenv" in args
      assert "/srv/pinned/src" in args
      assert "/work/fixtures/order.json" in args
      refute "AZURE_DEVOPS_PAT" in args
      refute "must_be_dropped" in args

      # Refuses Docker specs, traversal execution_ids, secret source_path, and missing fixture sha256
      docker_spec = %{spec | profile: "docker_local"}

      assert {:error, :docker_explicitly_excluded} =
               LinuxBackend.build_execution_command(docker_spec, paths)

      for bad_id <- [".", "..", "../escape", "exec.dot", "exec/slash"] do
        assert {:error, :invalid_execution_id} =
                 LinuxBackend.build_execution_command(%{spec | execution_id: bad_id}, paths)
      end

      assert {:error, {:forbidden_host_path, _}} =
               LinuxBackend.build_execution_command(%{spec | source_path: "/etc/shadow"}, paths)

      assert {:error, {:missing_fixture_sha256, _}} =
               LinuxBackend.build_execution_command(
                 %{
                   spec
                   | fixtures: [
                       %{host_path: "/srv/fixtures/abc", mount_as: "/work/fixtures/order.json"}
                     ]
                 },
                 paths,
                 allowed_host_roots: ["/srv/pinned", "/srv/fixtures"]
               )
    end

    test "LinuxBackend.verify_cleanup fails closed on missing rows, deactivating scopes, systemctl errors, existing work_dir, and live os_pid, and survives ephemeral worker exit" do
      # Ensure long-lived manager owns :beam_linux_backend_runs
      {:ok, _mgr} = Manager.start_link(name: nil, runner: FakeRunner)
      assert :ets.whereis(:beam_linux_backend_runs) != :undefined

      # Insert tracking row from an ephemeral process that exits immediately
      exec_id = "cleanup_test_#{System.unique_integer([:positive, :monotonic])}"
      work_dir = Path.join(System.tmp_dir!(), "beam_lb_wd_#{exec_id}")
      File.mkdir_p!(work_dir)
      on_exit(fn -> File.rm_rf(work_dir) end)

      {ephemeral, ref} =
        spawn_monitor(fn ->
          :ets.insert(
            :beam_linux_backend_runs,
            {exec_id,
             %{
               execution_id: exec_id,
               scope_unit: "beam-sbx-#{exec_id}",
               scope_mode: :user,
               work_dir: work_dir,
               stderr_path: nil,
               os_pid: 42_424
             }}
          )
        end)

      assert_receive {:DOWN, ^ref, :process, ^ephemeral, :normal}
      # Table and entry survive ephemeral worker exit!
      assert [{^exec_id, _}] = :ets.lookup(:beam_linux_backend_runs, exec_id)

      fake_find = fn
        "systemctl" -> "/usr/bin/systemctl"
        "kill" -> "/bin/kill"
        _ -> nil
      end

      # 1. Missing tracking record fails closed (NEVER cleaned?: true!)
      assert {:ok, %CleanupReceipt{cleaned?: false, reason: :missing_execution_tracking_record}} =
               LinuxBackend.verify_cleanup("never_tracked_id_999", find_executable: fake_find)

      # 2. Existing work_dir fails closed
      clean_cmd = fn
        "/usr/bin/systemctl", _args, _ ->
          {"LoadState=loaded\nActiveState=inactive\nMainPID=0\nTasksCurrent=0\n", 0}

        "/bin/kill", ["-0", "42424"], _ ->
          {"", 1}
      end

      assert {:ok,
              %CleanupReceipt{
                cleaned?: false,
                work_dir_removed?: false,
                reason: :work_dir_still_exists
              }} =
               LinuxBackend.verify_cleanup(exec_id,
                 find_executable: fake_find,
                 cmd_runner: clean_cmd
               )

      File.rm_rf!(work_dir)

      # 3. "deactivating" scope fails closed
      deactivating_cmd = fn
        "/usr/bin/systemctl", _args, _ ->
          {"LoadState=loaded\nActiveState=deactivating\nMainPID=0\nTasksCurrent=0\n", 0}

        "/bin/kill", ["-0", "42424"], _ ->
          {"", 1}
      end

      assert {:ok, %CleanupReceipt{cleaned?: false, reason: :scope_still_deactivating}} =
               LinuxBackend.verify_cleanup(exec_id,
                 find_executable: fake_find,
                 cmd_runner: deactivating_cmd
               )

      # 4. TasksCurrent=[not set] on loaded unit fails closed
      not_set_cmd = fn
        "/usr/bin/systemctl", _args, _ ->
          {"LoadState=loaded\nActiveState=inactive\nMainPID=0\nTasksCurrent=[not set]\n", 0}

        "/bin/kill", ["-0", "42424"], _ ->
          {"", 1}
      end

      assert {:ok, %CleanupReceipt{cleaned?: false, reason: :unverified_cgroup_state}} =
               LinuxBackend.verify_cleanup(exec_id,
                 find_executable: fake_find,
                 cmd_runner: not_set_cmd
               )

      # 5. systemctl error or absence fails closed
      err_cmd = fn
        "/usr/bin/systemctl", _args, _ -> {"Failed to connect to bus", 1}
        "/bin/kill", ["-0", "42424"], _ -> {"", 1}
      end

      assert {:ok, %CleanupReceipt{cleaned?: false, reason: {:systemctl_show_failed, 1}}} =
               LinuxBackend.verify_cleanup(exec_id,
                 find_executable: fake_find,
                 cmd_runner: err_cmd
               )

      assert {:ok, %CleanupReceipt{cleaned?: false, reason: :systemctl_unavailable}} =
               LinuxBackend.verify_cleanup(exec_id,
                 find_executable: fn _ -> nil end,
                 cmd_runner: clean_cmd
               )

      # 6. Live os_pid fails closed
      alive_pid_cmd = fn
        "/usr/bin/systemctl", _args, _ ->
          {"LoadState=loaded\nActiveState=inactive\nMainPID=0\nTasksCurrent=0\n", 0}

        "/bin/kill", ["-0", "42424"], _ ->
          {"", 0}
      end

      assert {:ok,
              %CleanupReceipt{
                cleaned?: false,
                remaining_pids: [42_424],
                reason: {:os_pid_still_alive, 42_424}
              }} =
               LinuxBackend.verify_cleanup(exec_id,
                 find_executable: fake_find,
                 cmd_runner: alive_pid_cmd
               )

      # 7. All checks pass -> cleaned?: true
      assert {:ok,
              %CleanupReceipt{
                cleaned?: true,
                work_dir_removed?: true,
                processes_terminated?: true
              }} =
               LinuxBackend.verify_cleanup(exec_id,
                 find_executable: fake_find,
                 cmd_runner: clean_cmd
               )

      # 8. probe_cgroup_v2 verifies all enforced directives (MemoryMax, MemorySwapMax, CPUQuota, TasksMax)
      parent = self()

      probe_cmd = fn
        "/usr/bin/bwrap", ["--version"], _ ->
          {"bubblewrap 0.9.0\n", 0}

        "/usr/bin/bwrap", _args, _ ->
          {"", 0}

        "/usr/bin/systemd-run", args, _ ->
          send(parent, {:systemd_probe_args, args})
          {"", 0}
      end

      assert {:ok, %CapabilityReport{available?: true}} =
               LinuxBackend.capabilities(
                 os_type: {:unix, :linux},
                 find_executable: fn
                   "bwrap" -> "/usr/bin/bwrap"
                   "systemd-run" -> "/usr/bin/systemd-run"
                   _ -> nil
                 end,
                 file_exists?: fn _ -> true end,
                 cmd_runner: probe_cmd,
                 ex_sandbox_capabilities_fn: fn ->
                   [
                     %ExSandbox.Capability{name: :filesystem_confinement, available?: true},
                     %ExSandbox.Capability{name: :resource_limits, available?: true},
                     %ExSandbox.Capability{name: :memory_cap, available?: true},
                     %ExSandbox.Capability{name: :cpu_cap, available?: true}
                   ]
                 end,
                 hardening_tier_fn: fn -> "ok" end
               )

      assert_receive {:systemd_probe_args, probe_args}
      assert "MemoryMax=64M" in probe_args
      assert "MemorySwapMax=0" in probe_args
      assert "CPUQuota=100%" in probe_args
      assert "TasksMax=32" in probe_args
      assert "KillMode=control-group" in probe_args
    end

    test "LinuxWorker validates hardened SSH ForceCommand args (-F /dev/null --, strict user/host/timeout), enforces network=:none, preflight, and monotonic deadline" do
      assert {:ok, {_bin, ssh_args}} =
               LinuxWorker.build_ssh_args(%{
                 ssh_host: "10.0.0.15",
                 ssh_user: "beam_worker",
                 ssh_identity_file: "/tmp/worker_ed25519",
                 ssh_port: 2222
               })

      assert "-F" in ssh_args
      assert "/dev/null" in ssh_args
      assert "BatchMode=yes" in ssh_args
      assert "IdentitiesOnly=yes" in ssh_args
      assert "ForwardAgent=no" in ssh_args
      assert "ClearAllForwardings=yes" in ssh_args
      assert "PermitLocalCommand=no" in ssh_args
      assert "StrictHostKeyChecking=yes" in ssh_args
      # `--` MUST appear immediately before `user@host`
      assert Enum.take(ssh_args, -2) == ["--", "beam_worker@10.0.0.15"]

      # Rejects SSH option injection (leading `-`), whitespace, and non-positive connect_timeout
      assert {:error, :invalid_ssh_user} =
               LinuxWorker.build_ssh_args(%{
                 ssh_host: "10.0.0.15",
                 ssh_user: "-oProxyCommand=id",
                 ssh_identity_file: "/tmp/worker_ed25519"
               })

      assert {:error, :invalid_ssh_host} =
               LinuxWorker.build_ssh_args(%{
                 ssh_host: "-oProxyCommand=id",
                 ssh_user: "beam_worker",
                 ssh_identity_file: "/tmp/worker_ed25519"
               })

      assert {:error, :invalid_ssh_host} =
               LinuxWorker.build_ssh_args(%{
                 ssh_host: "10.0.0.15 id",
                 ssh_user: "beam_worker",
                 ssh_identity_file: "/tmp/worker_ed25519"
               })

      assert {:error, :invalid_ssh_connect_timeout} =
               LinuxWorker.build_ssh_args(%{
                 ssh_host: "10.0.0.15",
                 ssh_identity_file: "/tmp/worker_ed25519",
                 connect_timeout_sec: 0
               })

      assert {:error, :insecure_strict_host_key_checking} =
               LinuxWorker.build_ssh_args(%{
                 ssh_host: "10.0.0.15",
                 ssh_identity_file: "/tmp/worker_ed25519",
                 strict_host_key_checking: "no"
               })

      assert {:error, :docker_explicitly_excluded} =
               LinuxWorker.build_ssh_args(%{
                 ssh_host: "10.0.0.15",
                 ssh_identity_file: "/tmp/worker_ed25519",
                 transport: :docker
               })

      # Rejects non-offline network and traversal execution_id
      assert {:error, :non_offline_network_prohibited} =
               LinuxWorker.run_check(
                 %RunSpec{execution_id: "lw-net-1", network: :open, command: {"mix", ["test"]}},
                 transport_fun: fn _, _ -> flunk("must not send RPC for non-offline spec") end
               )

      assert {:error, :invalid_execution_id} =
               LinuxWorker.run_check(%RunSpec{execution_id: "..", command: {"mix", ["test"]}},
                 transport_fun: fn _, _ -> flunk("must not send RPC for invalid execution_id") end
               )

      # Refuses remote execution when remote preflight reports available?: false
      blocked_preflight = fn "preflight", _ ->
        {:ok,
         Jason.encode!(%{
           "protocol" => "beam_linux_worker/v1",
           "status" => "ok",
           "payload" => %{"available?" => false, "reason" => "cgroup_v2_unavailable"}
         })}
      end

      assert {:error, {:isolation_unavailable, :cgroup_v2_unavailable}} =
               LinuxWorker.run_check(
                 %RunSpec{execution_id: "lw-blk-1", command: {"mix", ["test"]}},
                 transport_fun: blocked_preflight
               )

      # Monotonic wall-clock deadline defeats slow-drip stdout chunks over SSH port
      drip_script =
        Path.join(
          System.tmp_dir!(),
          "beam_slow_drip_#{System.unique_integer([:positive, :monotonic])}.sh"
        )

      File.write!(drip_script, """
      #!/bin/sh
      i=0
      while [ "$i" -lt 30 ]; do
        printf 'x'
        /bin/sleep 0.03
        i=$((i + 1))
      done
      """)

      File.chmod!(drip_script, 0o700)
      on_exit(fn -> File.rm(drip_script) end)

      started_ms = System.monotonic_time(:millisecond)

      assert {:ok, %CapabilityReport{available?: false, reason: :worker_timeout}} =
               LinuxWorker.capabilities(
                 ssh_executable: drip_script,
                 ssh_host: "10.0.0.15",
                 ssh_user: "beam_worker",
                 ssh_identity_file: "/tmp/worker_ed25519",
                 rpc_timeout_ms: 150
               )

      elapsed_ms = System.monotonic_time(:millisecond) - started_ms
      assert elapsed_ms < 700

      # Envelope round-trip & corrupt reply rejection
      encoded =
        LinuxWorker.encode_envelope("preflight", %{profile: "ex_sandbox_bwrap_offline"}, "req-1")

      assert String.ends_with?(encoded, "\n")

      ok_reply =
        Jason.encode!(%{
          "protocol" => "beam_linux_worker/v1",
          "status" => "ok",
          "payload" => %{
            "available?" => true,
            "userns_ok" => true,
            "netns_ok" => true,
            "cgroup_v2_ok" => true
          }
        })

      assert {:ok, %{"available?" => true}} = LinuxWorker.decode_envelope(ok_reply)

      assert {:error, {:corrupt_worker_reply, _}} =
               LinuxWorker.decode_envelope("not-json-garbage")

      # Preflight and disconnect -> forced cancel + verify_cleanup round-trip
      parent = self()

      transport_fun = fn action, _envelope ->
        send(parent, {:worker_rpc, action})

        case action do
          "preflight" ->
            {:ok, ok_reply}

          "run_check" ->
            {:error, :ssh_disconnected}

          "cancel" ->
            {:ok,
             Jason.encode!(%{
               "protocol" => "beam_linux_worker/v1",
               "status" => "ok",
               "payload" => %{}
             })}

          "verify_cleanup" ->
            {:ok,
             Jason.encode!(%{
               "protocol" => "beam_linux_worker/v1",
               "status" => "ok",
               "payload" => %{
                 "cleaned?" => true,
                 "work_dir_removed?" => true,
                 "processes_terminated?" => true,
                 "cgroup_cleaned?" => true,
                 "remaining_pids" => []
               }
             })}
        end
      end

      assert {:ok, %CapabilityReport{available?: true}} =
               LinuxWorker.capabilities(transport_fun: transport_fun)

      assert_receive {:worker_rpc, "preflight"}

      spec = %RunSpec{
        execution_id: "lw-disc-1",
        check_name: "checkout_regression",
        command: {"mix", ["test"]},
        commit_sha: @candidate_sha
      }

      assert {:ok,
              %RunResult{status: :error, reason: :ssh_disconnected, cleanup_receipt: receipt}} =
               LinuxWorker.run_check(spec, transport_fun: transport_fun)

      assert receipt.cleaned? == true
      assert_receive {:worker_rpc, "preflight"}
      assert_receive {:worker_rpc, "run_check"}
      assert_receive {:worker_rpc, "cancel"}
      assert_receive {:worker_rpc, "verify_cleanup"}
    end

    test "sandbox modules respect ex_sandbox 1.6.0 public boundary and never reference Docker or private modules" do
      sandbox_files = Path.wildcard(Path.expand("../../lib/beam/sandbox/**/*.ex", __DIR__))
      assert length(sandbox_files) >= 6

      for file <- sandbox_files do
        src = File.read!(file)

        refute src =~ "ExSandbox.Mechanism.Docker",
               "#{file} must never reference Docker mechanism"

        refute src =~ "ExSandbox.Hardening.Linux",
               "#{file} must not call private ExSandbox.Hardening.Linux"

        refute src =~ "ExSandbox.Hardening.Darwin",
               "#{file} must not call private ExSandbox.Hardening.Darwin"

        refute src =~ "ExSandbox.Internal", "#{file} must not call private ExSandbox.Internal"
      end

      boundary_path = Application.app_dir(:ex_sandbox, "priv/boundary.md")
      assert File.exists?(boundary_path)
    end
  end

  # ---------------------------------------------------------------------------
  # 5. Live Linux Isolation Verification Suite (@tag :linux_sandbox)
  # ---------------------------------------------------------------------------

  describe "Live Linux isolation (@tag :linux_sandbox)" do
    @describetag :linux_sandbox

    test "blocks outbound egress, hides $HOME and host secrets, enforces ro source + timeout/memory kill, and verifies cleanup" do
      assert {:ok, %CapabilityReport{available?: true}} = LinuxBackend.capabilities([])

      tmp_root =
        Path.join(
          System.tmp_dir!(),
          "beam_live_sbx_#{System.unique_integer([:positive, :monotonic])}"
        )

      src_dir = Path.join(tmp_root, "src")
      host_secret_file = Path.join(tmp_root, "host_secret.txt")
      File.mkdir_p!(src_dir)
      File.write!(Path.join(src_dir, "hello.txt"), "pinned-ro-content")
      File.write!(host_secret_file, "TOP_SECRET_HOST_VALUE")

      on_exit(fn -> File.rm_rf(tmp_root) end)

      # 1. Read-only source + writable disposable /work/tmp + invisible host secret & $HOME
      spec_iso = %RunSpec{
        execution_id: "live-iso-1",
        check_name: "isolation_check",
        source_path: src_dir,
        working_dir: "/work/source",
        command:
          {"/bin/sh",
           [
             "-c",
             """
             set -e
             cat /work/source/hello.txt
             touch /work/tmp/writable_ok
             if touch /work/source/should_fail 2>/dev/null; then exit 11; fi
             if test -e "#{host_secret_file}"; then exit 12; fi
             if test "$HOME" != "/work/home"; then exit 13; fi
             """
           ]},
        limits: %{wall_timeout_sec: 15, cpu_millicores: 1000, memory_mb: 256, max_pids: 64}
      }

      assert {:ok, %RunResult{status: :passed, stdout: stdout, cleanup_receipt: receipt}} =
               LinuxBackend.run_check(spec_iso)

      assert stdout =~ "pinned-ro-content"
      assert receipt.cleaned? == true
      assert receipt.work_dir_removed? == true
      assert receipt.processes_terminated? == true

      # 2. Outbound network egress blocked (ENETUNREACH / zero routes in netns)
      spec_net = %RunSpec{
        execution_id: "live-net-1",
        check_name: "egress_check",
        source_path: src_dir,
        working_dir: "/work/source",
        command: {"/bin/sh", ["-c", "test \"$(wc -l < /proc/net/route)\" -le 1"]},
        limits: %{wall_timeout_sec: 15, cpu_millicores: 1000, memory_mb: 256, max_pids: 64}
      }

      assert {:ok, %RunResult{status: :passed, cleanup_receipt: %CleanupReceipt{cleaned?: true}}} =
               LinuxBackend.run_check(spec_net)

      # 3. Wall-clock timeout kills runaway sleep and confirms cleanup
      spec_timeout = %RunSpec{
        execution_id: "live-timeout-1",
        check_name: "timeout_check",
        source_path: src_dir,
        working_dir: "/work/source",
        command: {"/bin/sleep", ["30"]},
        limits: %{wall_timeout_sec: 1, cpu_millicores: 1000, memory_mb: 256, max_pids: 64}
      }

      assert {:ok, %RunResult{status: :timed_out, cleanup_receipt: timeout_receipt}} =
               LinuxBackend.run_check(spec_timeout, timeout_ms: 500)

      assert timeout_receipt.cleaned? == true
      assert timeout_receipt.work_dir_removed? == true
      assert timeout_receipt.remaining_pids == []
    end
  end

  defp wait_for_queue_len!(manager, expected_len, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_queue_len!(manager, expected_len, deadline)
  end

  defp do_wait_queue_len!(manager, expected_len, deadline) do
    if Manager.status(manager).queue_length >= expected_len do
      :ok
    else
      if System.monotonic_time(:millisecond) >= deadline do
        raise "timed out waiting for Manager queue length #{expected_len}"
      else
        receive do
        after
          10 -> do_wait_queue_len!(manager, expected_len, deadline)
        end
      end
    end
  end

  defmodule SlowProbeRunner do
    @behaviour Beam.Sandbox.Runner

    alias Beam.Sandbox.Runner.{CapabilityReport, CleanupReceipt, RunResult}

    @impl true
    def capabilities(opts) do
      if test_pid = Keyword.get(opts, :test_pid) do
        send(test_pid, {:slow_probe_started, self()})

        receive do
          :release_probe -> :ok
        after
          5_000 -> :ok
        end
      end

      {:ok,
       %CapabilityReport{
         runner: __MODULE__,
         available?: true,
         status: :ok,
         profile: "ex_sandbox_bwrap_offline",
         environment_digest: String.duplicate("a", 64),
         checked_at: DateTime.utc_now()
       }}
    end

    @impl true
    def run_check(spec, _opts) do
      {:ok,
       %RunResult{
         execution_id: spec.execution_id,
         status: :passed,
         exit_code: 0,
         stdout: "ok",
         stderr: "",
         runner: __MODULE__
       }}
    end

    @impl true
    def cancel(_id, _opts), do: :ok

    @impl true
    def verify_cleanup(id, _opts) do
      {:ok,
       %CleanupReceipt{
         execution_id: id,
         cleaned?: true,
         work_dir_removed?: true,
         processes_terminated?: true,
         cgroup_cleaned?: true,
         verified_at: DateTime.utc_now()
       }}
    end
  end
end
