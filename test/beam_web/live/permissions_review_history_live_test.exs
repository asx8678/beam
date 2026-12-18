defmodule BeamWeb.PermissionsReviewHistoryLiveTest do
  use BeamWeb.ConnCase, async: false

  import Ecto.Query

  alias Beam.{Approvals, Auth, Budget, Projects, Repo, Runs, RunSupervisor}
  alias Beam.Auth.LocalSession
  alias Beam.Connectors.FakeAzureDevOps
  alias Beam.Git.{CLI, FakeProvider, Mirror}
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Runners.FakeRunner

  alias Beam.Schemas.{
    BudgetReservation,
    EvidenceItem,
    ExternalAction,
    PendingDecision,
    PlanRevision,
    Project,
    Run,
    RunEvent,
    Task,
    TaskAttempt,
    TaskWriteReservation,
    Validations
  }

  alias Beam.TestSupport.GitFixture
  alias Beam.Workers.Supervisor, as: WorkersSupervisor

  @base_sha String.duplicate("a", 40)
  @head_sha String.duplicate("b", 40)
  @cand_sha String.duplicate("c", 40)
  @drifted_sha String.duplicate("d", 40)
  @ext_sha "7b4f0c2" <> String.duplicate("9", 33)
  @env_digest String.duplicate("e", 64)

  setup %{conn: conn} do
    {:ok, _} = LocalSession.ensure_initialized()
    raw_token = LocalSession.read_operator_token()
    {:ok, operator} = Auth.authenticate_token(raw_token)

    original_data_dir = Application.get_env(:beam, :data_dir)

    tmp_data_dir =
      Path.join(
        System.tmp_dir!(),
        "beam_ui_review_data_#{System.unique_integer([:positive, :monotonic])}"
      )

    File.mkdir_p!(tmp_data_dir)
    Application.put_env(:beam, :data_dir, tmp_data_dir)

    FakeAzureDevOps.reset()
    FakeProvider.reset(nil, start_pr_number: 42)
    FakeRunner.reset()

    on_exit(fn ->
      stop_all_supervised_runs_and_workers()
      FakeAzureDevOps.reset()
      FakeProvider.reset(nil, start_pr_number: 42)
      FakeRunner.reset()
      Application.put_env(:beam, :data_dir, original_data_dir)
      File.rm_rf(tmp_data_dir)
    end)

    authed_conn = log_in_operator(conn)

    %{
      conn: authed_conn,
      raw_conn: conn,
      operator: operator,
      raw_token: raw_token,
      tmp_data_dir: tmp_data_dir
    }
  end

  defp stop_all_supervised_runs_and_workers do
    # Stop dispatch and monitoring before shutting down workers using the shared connection.
    if Process.whereis(RunSupervisor) do
      for pid <- RunSupervisor.which_runs() do
        _ = RunSupervisor.stop_run(pid)
      end
    end

    if Process.whereis(WorkersSupervisor) do
      for pid <- WorkersSupervisor.which_workers() do
        _ = WorkersSupervisor.stop_worker(pid)
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Seed Helpers
  # ---------------------------------------------------------------------------

  defp seed_project_and_run(opts \\ []) do
    now = Validations.utc_now_usec()
    unique = System.unique_integer([:positive, :monotonic])
    read_only? = Keyword.get(opts, :read_only_mode, false)
    mode = Keyword.get(opts, :mode, if(read_only?, do: "pr_review", else: "bug_fix"))
    risk_category = Keyword.get(opts, :risk_category, "routine")
    base_sha = Keyword.get(opts, :base_commit_sha, @base_sha)
    head_sha = Keyword.get(opts, :head_commit_sha, @head_sha)

    candidate_sha =
      Keyword.get(opts, :candidate_commit_sha, if(read_only?, do: nil, else: @cand_sha))

    named_checks =
      Keyword.get(opts, :named_checks, [
        %{
          "name" => "checkout_regression",
          "command" => ["mix", "test", "test/checkout_test.exs"],
          "runner_profile" => "ex_sandbox_bwrap_offline",
          "preapproved_offline" => true
        }
      ])

    permitted_connectors =
      Keyword.get(opts, :permitted_connectors, [
        %{
          "connector" => "azure_devops",
          "enabled" => true,
          "scope" => "read_only",
          "organization" => "Demo",
          "project" => "Shop",
          "repository" => "fixtures",
          "allowed_paths" => ["/checkout/"]
        }
      ])

    project =
      %Project{}
      |> Project.changeset(%{
        id: Validations.uuid7(),
        name: Keyword.get(opts, :project_name, "shop-proj-#{unique}"),
        repo_url: Keyword.get(opts, :repo_url, "https://example.local/demo/shop.git"),
        local_mirror_path: Keyword.get(opts, :local_mirror_path),
        default_branch: Keyword.get(opts, :default_branch, "main"),
        named_checks_json: named_checks,
        permitted_connectors_json: permitted_connectors,
        pr_automation_reaches_prod: Keyword.get(opts, :pr_automation_reaches_prod, "no"),
        safe_publish_branch_prefix: Keyword.get(opts, :safe_publish_branch_prefix, "beam/")
      })
      |> Repo.insert!()

    run_id = Validations.uuid7()

    run_branch =
      if read_only? do
        nil
      else
        Keyword.get(opts, :run_branch, "refs/beam/runs/#{run_id}")
      end

    opus_allowance =
      Keyword.get(
        opts,
        :opus_turn_allowance,
        case risk_category do
          "critical" -> 2
          "complex" -> 1
          _ -> 0
        end
      )

    run =
      %Run{}
      |> Run.changeset(%{
        id: run_id,
        project_id: project.id,
        mode: mode,
        goal: Keyword.get(opts, :goal, "Verify checkout regression and fix off-by-one"),
        pr_url: Keyword.get(opts, :pr_url),
        pr_ref: Keyword.get(opts, :pr_ref),
        read_only_mode: read_only?,
        base_commit_sha: base_sha,
        head_commit_sha: head_sha,
        candidate_commit_sha: candidate_sha,
        run_branch: run_branch,
        frozen_reproducer_digest: Keyword.get(opts, :frozen_reproducer_digest),
        environment_digest: @env_digest,
        data_sources_json: Keyword.get(opts, :data_sources, []),
        status: Keyword.get(opts, :status, "running"),
        risk_category: risk_category,
        opus_turn_allowance: opus_allowance,
        opus_turns_spent: Keyword.get(opts, :opus_turns_spent, 0),
        opus_turns_reserved: Keyword.get(opts, :opus_turns_reserved, 0),
        opus_final_review_required:
          Keyword.get(opts, :opus_final_review_required, risk_category == "critical"),
        opus_final_review_candidate_sha: Keyword.get(opts, :opus_final_review_candidate_sha),
        human_critical_review_candidate_sha:
          Keyword.get(opts, :human_critical_review_candidate_sha),
        credit_limit_micros: 5_000_000,
        credits_reported_total_micros: Keyword.get(opts, :credits_reported_total_micros, 0),
        time_limit_sec: 3600,
        deadline_at: DateTime.add(now, 3600, :second),
        policy_version_snapshot: project.policy_version,
        started_at: now,
        completed_at: Keyword.get(opts, :completed_at)
      })
      |> Repo.insert!()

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
        reason: "Wave 4 LiveView test plan",
        proposal_json: %{"based_on_revision" => 0},
        status: "accepted",
        created_at: now
      })
      |> Repo.insert!()

    %{project: project, run: run, plan_rev: plan_rev}
  end

  defp insert_task!(run, plan_rev, attrs) do
    unique = System.unique_integer([:positive, :monotonic])
    kind = Map.get(attrs, :kind, "verify")

    base = %{
      id: Validations.uuid7(),
      run_id: run.id,
      plan_revision_id: plan_rev.id,
      logical_key: "task_#{kind}_#{unique}",
      kind: kind,
      objective: "Execute #{kind} task #{unique}",
      expected_deliverable: "Verified #{kind} output",
      worker_profile:
        case kind do
          "reproduce" -> "deterministic_sandbox"
          "verify" -> "deterministic_sandbox"
          "edit" -> "haiku_edit"
          _ -> "haiku_read_only"
        end,
      requires_worktree: kind == "edit",
      write_paths_json: if(kind == "edit", do: ["lib/pricing.ex"], else: []),
      input_refs_json: [],
      query_fingerprint: Validations.sha256_hex("lv_fp_#{unique}"),
      check_name: if(kind in ["reproduce", "verify"], do: "checkout_regression", else: nil),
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

  defp insert_attempt!(run, task, attrs \\ %{}) do
    now = Validations.utc_now_usec()

    base = %{
      id: Validations.uuid7(),
      run_id: run.id,
      task_id: task.id,
      attempt_number: 1,
      plan_revision: 1,
      worker_node: "test:1",
      model_id: "haiku_5_5",
      requested_effort: "default",
      verified_effort: "default",
      base_commit_sha: run.candidate_commit_sha || run.base_commit_sha,
      result_commit_sha: run.candidate_commit_sha || run.base_commit_sha,
      process_status: "exited_ok",
      outcome_status: "completed_valid",
      started_at: now,
      heartbeat_at: now,
      finished_at: now
    }

    %TaskAttempt{}
    |> TaskAttempt.changeset(Map.merge(base, attrs))
    |> Repo.insert!()
  end

  defp insert_evidence!(project, run, task, attempt, attrs) do
    now = Validations.utc_now_usec()
    checks = Jason.decode!(project.named_checks_json)
    check_name = Map.get(attrs, :check_name, task.check_name || "checkout_regression")
    check_def = Enum.find(checks, &(&1["name"] == check_name)) || hd(checks)

    commit_sha = Map.get(attrs, :commit_sha, run.candidate_commit_sha || run.head_commit_sha)
    inputs_digest = Map.get(attrs, :inputs_digest, Policy.compute_inputs_digest([]))
    check_digest = Map.get(attrs, :check_digest, Policy.compute_check_digest(check_def))
    frozen_digest = Map.get(attrs, :frozen_reproducer_digest, run.frozen_reproducer_digest)

    composite =
      Policy.compute_composite_binding_digest(%{
        commit_sha: commit_sha,
        inputs_digest: inputs_digest,
        check_digest: check_digest,
        frozen_reproducer_digest: frozen_digest,
        environment_digest: run.environment_digest,
        policy_version: project.policy_version
      })

    base = %{
      id: Validations.uuid7(),
      run_id: run.id,
      task_id: task.id,
      attempt_id: attempt.id,
      evidence_kind: "verification_check",
      certainty: "confirmed",
      summary_redacted: "#{check_name} passed on #{String.slice(commit_sha, 0, 7)}",
      structured_payload_json: Jason.encode!(%{"check_name" => check_name, "passed" => true}),
      source_ref: "check:#{check_name}",
      observed_at: now,
      scope_description: "Candidate verification",
      commit_sha: commit_sha,
      inputs_digest: inputs_digest,
      check_digest: check_digest,
      frozen_reproducer_digest: frozen_digest,
      environment_digest: run.environment_digest,
      policy_version: project.policy_version,
      composite_binding_digest: composite,
      assertions_passed: true,
      applicability_status: "valid"
    }

    %EvidenceItem{}
    |> EvidenceItem.changeset(Map.merge(base, Map.drop(attrs, [:check_name])))
    |> Repo.insert!()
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

  # ===========================================================================
  # 1. PermissionsLive (M6)
  # ===========================================================================

  describe "PermissionsLive (M6)" do
    test "renders exact Section 6 verified fields and HTML-escapes untrusted agent rationale", %{
      conn: conn
    } do
      %{run: run, plan_rev: rev} = seed_project_and_run(pr_ref: "PR 248")
      task = insert_task!(run, rev, %{logical_key: "checkout_verify", status: "ready"})

      FakeAzureDevOps.put_fixture(
        "Demo",
        "Shop",
        "fixtures",
        @ext_sha,
        "/checkout/order.json",
        ~s({"order_id": "ord-248", "total_cents": 900})
      )

      xss_rationale = ~s|Missing order fixture <script>alert("xss")</script> for checkout test|

      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: task.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          resource: ado_resource(),
          agent_rationale: xss_rationale,
          exact_operation: "SPOOFED BY AGENT"
        })

      assert FakeAzureDevOps.fetch_count() == 0

      {:ok, _view, html} = live(conn, "/runs/#{run.id}/permissions")

      # Section 6 header & badge
      assert html =~ "Read one Azure DevOps file?"
      assert html =~ "Approval needed"
      assert html =~ "remaining"

      # Server-generated verified fields
      assert html =~ "PR 248"
      assert html =~ "checkout_regression"
      assert html =~ String.slice(decision.candidate_commit_sha, 0, 7)
      assert html =~ decision.base_commit_sha
      assert html =~ decision.candidate_commit_sha
      assert html =~ @ext_sha
      assert html =~ decision.inputs_digest
      assert html =~ "v#{decision.policy_version}"
      assert html =~ "ExSandbox · Bubblewrap on Linux · Offline"
      assert html =~ "ex_sandbox_bwrap_offline"
      assert html =~ "/checkout/order.json"
      assert html =~ "Demo"
      assert html =~ "Shop"
      assert html =~ "fixtures"
      assert html =~ "No test logs or source code are uploaded"
      assert html =~ "One read-only fixture"
      assert html =~ "One fetch for this run and check"
      refute html =~ "SPOOFED BY AGENT"

      # Visually separated untrusted rationale box, strictly HTML-escaped (zero raw/1)
      assert html =~ "Why (Agent-provided rationale — unverified)"
      assert html =~ "&lt;script&gt;alert(&quot;xss&quot;)&lt;/script&gt;"
      refute html =~ ~s|<script>alert("xss")</script>|

      # Global /permissions route also displays the pending card
      {:ok, _all_view, all_html} = live(conn, "/permissions")
      assert all_html =~ "Read one Azure DevOps file?"
      assert all_html =~ decision.request_binding_digest
    end

    test "two LiveView tabs concurrently clicking fetch_once perform exactly 1 fetch, record SHA-256, leak 0 credentials, and notify losing tab",
         %{conn: conn, raw_token: raw_token} do
      %{run: run, plan_rev: rev} = seed_project_and_run(pr_ref: "PR 248")
      task = insert_task!(run, rev, %{logical_key: "checkout_race_lv", status: "ready"})

      secret_pat = "ado_liveview_secret_pat_never_render_998877"
      FakeAzureDevOps.set_secret(secret_pat)

      payload_json = ~s({"order_id": "ord-42", "total_cents": 900})
      expected_sha256 = Validations.sha256_hex(payload_json)

      FakeAzureDevOps.put_fixture(
        "Demo",
        "Shop",
        "fixtures",
        @ext_sha,
        "/checkout/order.json",
        payload_json
      )

      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: task.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          resource: ado_resource(),
          agent_rationale: "Need pinned sample order JSON to reproduce checkout bug"
        })

      assert FakeAzureDevOps.fetch_count() == 0

      # Mount two independent LiveView tabs on the same pending decision
      {:ok, tab1, html1_before} = live(conn, "/runs/#{run.id}/permissions")
      {:ok, tab2, html2_before} = live(conn, "/runs/#{run.id}/permissions")

      assert html1_before =~ "fetch-once-#{decision.id}"
      assert html2_before =~ "fetch-once-#{decision.id}"
      assert FakeAzureDevOps.fetch_count() == 0

      # Fire concurrent fetch_once clicks from both LiveView tabs with distinct request_ids
      t1 =
        Elixir.Task.async(fn ->
          render_click(tab1, "fetch_once", %{
            "decision_id" => decision.id,
            "request_id" => "lv-tab-1-#{Validations.uuid7()}",
            "expected_binding_digest" => decision.request_binding_digest,
            "expected_policy_version" => Integer.to_string(decision.policy_version)
          })
        end)

      t2 =
        Elixir.Task.async(fn ->
          render_click(tab2, "fetch_once", %{
            "decision_id" => decision.id,
            "request_id" => "lv-tab-2-#{Validations.uuid7()}",
            "expected_binding_digest" => decision.request_binding_digest,
            "expected_policy_version" => Integer.to_string(decision.policy_version)
          })
        end)

      [html1_after, html2_after] = Elixir.Task.await_many([t1, t2], 15_000)

      # Exactly ONE external read occurred across the concurrent two-tab race
      assert FakeAzureDevOps.fetch_count() == 1

      # Exactly one tab succeeded and the losing tab saw already-decided
      winner_count =
        Enum.count(
          [html1_after, html2_after],
          &String.contains?(&1, "Approved and fetched read-only fixture once")
        )

      loser_count =
        Enum.count([html1_after, html2_after], fn h ->
          String.contains?(h, "already decided") and String.contains?(h, "approved_consumed")
        end)

      assert winner_count == 1
      assert loser_count == 1

      # SHA-256 persisted on external_actions and rendered in Decision History
      [ext_action] =
        Repo.all(from ea in ExternalAction, where: ea.pending_decision_id == ^decision.id)

      assert ext_action.status == "succeeded"
      assert ext_action.payload_digest == expected_sha256

      final_tab1_html = render(tab1)
      final_tab2_html = render(tab2)

      assert final_tab1_html =~ expected_sha256
      assert final_tab1_html =~ "approved_consumed"
      assert final_tab1_html =~ "local_owner"

      # Zero credentials leaked into rendered HTML of either tab
      for html <- [
            html1_before,
            html2_before,
            html1_after,
            html2_after,
            final_tab1_html,
            final_tab2_html
          ] do
        refute html =~ secret_pat
        refute html =~ raw_token
      end
    end

    test "deny blocks only dependent task, keeps independent task ready, and allows attaching an approved local snapshot",
         %{conn: conn} do
      %{run: run, plan_rev: rev} = seed_project_and_run()
      verify_task = insert_task!(run, rev, %{logical_key: "verify_checkout", status: "ready"})

      independent_task =
        insert_task!(run, rev, %{
          kind: "investigate",
          logical_key: "independent_scan",
          status: "ready"
        })

      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: verify_task.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          resource: ado_resource(),
          agent_rationale: "Request external fixture"
        })

      {:ok, view, _html} = live(conn, "/runs/#{run.id}/permissions")

      html_after_deny =
        view
        |> form("#decision-note-form-#{decision.id}")
        |> put_submitter("#deny-#{decision.id}")
        |> render_submit()

      assert FakeAzureDevOps.fetch_count() == 0
      assert html_after_deny =~ "Request denied"
      assert html_after_deny =~ "Attach Approved Local Snapshot"
      assert has_element?(view, "#attach-snapshot-form")

      assert Repo.get!(Task, verify_task.id).status == "blocked"
      assert Repo.get!(Task, verify_task.id).finding_status == "unverified"
      assert Repo.get!(Task, independent_task.id).status == "ready"

      # Submit approved local snapshot via the rendered form
      html_after_attach =
        view
        |> form("#attach-snapshot-form", %{
          "name" => "sanitized_order_snapshot",
          "path" => "/snapshots/order_sanitized.json",
          "notes" => "Exported without PII"
        })
        |> render_submit()

      assert html_after_attach =~ "Attached approved local snapshot"

      updated_run = Repo.get!(Run, run.id)
      sources = Jason.decode!(updated_run.data_sources_json)

      assert Enum.any?(sources, fn s ->
               s["name"] == "sanitized_order_snapshot" and
                 s["path"] == "/snapshots/order_sanitized.json" and
                 s["host_path"] == "/snapshots/order_sanitized.json"
             end)
    end

    test "blocked_no_override renders ZERO override button and rejects forged fetch_once with policy-blocked error",
         %{conn: conn} do
      %{run: run, plan_rev: rev} = seed_project_and_run()
      task = insert_task!(run, rev, %{logical_key: "prod_attempt", status: "ready"})

      {:blocked, blocked_decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: task.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          target_env: "production",
          resource: ado_resource(),
          agent_rationale: "Try querying production directly"
        })

      assert blocked_decision.status == "blocked_no_override"

      {:ok, view, html} = live(conn, "/runs/#{run.id}/permissions")

      # Renders policy rule, explanation, and remediation
      assert html =~ "Blocked Actions (Policy Prohibited)"
      assert html =~ "production_access_prohibited"
      assert html =~ "Blocked · No Override"
      assert html =~ blocked_decision.blocker_remediation

      # ZERO override button anywhere inside #blocked-actions-section (only non-override snapshot remediation & links)
      refute has_element?(view, "#blocked-actions-section button[phx-click='fetch_once']")
      refute has_element?(view, "#blocked-actions-section button[phx-click='approve_once']")
      refute has_element?(view, "#blocked-actions-section button[phx-click='deny']")
      refute has_element?(view, "#blocked-actions-section button[phx-click*='override']")
      refute has_element?(view, "#fetch-once-#{blocked_decision.id}")
      refute has_element?(view, "#approve-once-#{blocked_decision.id}")
      assert has_element?(view, "#blocked-attach-snapshot-#{blocked_decision.id}")
      assert has_element?(view, "#blocked-actions-section a[href='/setup']")
      assert has_element?(view, "#blocked-actions-section a[href='/runs/#{run.id}']")

      # Clicking non-override snapshot button opens local snapshot panel without altering blocked status
      view
      |> element("#blocked-attach-snapshot-#{blocked_decision.id}")
      |> render_click()

      assert has_element?(view, "#attach-snapshot-panel[phx-hook='ScrollIntoView']")
      assert Repo.get!(PendingDecision, blocked_decision.id).status == "blocked_no_override"

      # Forged fetch_once event targeting blocked_no_override is unconditionally rejected
      html_forged =
        render_click(view, "fetch_once", %{
          "decision_id" => blocked_decision.id,
          "request_id" => "forged-override-#{Validations.uuid7()}",
          "expected_binding_digest" => blocked_decision.request_binding_digest,
          "expected_policy_version" => Integer.to_string(blocked_decision.policy_version)
        })

      assert html_forged =~ "Policy blocked (no override permitted)"
      assert FakeAzureDevOps.fetch_count() == 0
      assert Repo.get!(PendingDecision, blocked_decision.id).status == "blocked_no_override"

      assert Repo.exists?(
               from e in RunEvent,
                 where:
                   e.run_id == ^run.id and
                     e.event_type == "decision_override_rejected" and
                     e.entity_id == ^blocked_decision.id
             )
    end

    test "failed approved fetch flashes :error via format_reason and opens snapshot fallback instead of green success",
         %{conn: conn} do
      %{run: run, plan_rev: rev} = seed_project_and_run(pr_ref: "PR 249")
      task = insert_task!(run, rev, %{logical_key: "checkout_fetch_fail", status: "ready"})

      FakeAzureDevOps.inject_fault(:timeout)

      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: task.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          resource: ado_resource(),
          agent_rationale: "Fetch fixture that will time out upstream"
        })

      {:ok, view, _html} = live(conn, "/runs/#{run.id}/permissions")

      html_after =
        view
        |> form("#decision-note-form-#{decision.id}")
        |> put_submitter("#fetch-once-#{decision.id}")
        |> render_submit()

      assert has_element?(view, "#flash-error")
      refute has_element?(view, "#flash-info")
      assert html_after =~ "Approval recorded, but connector fetch failed"
      assert html_after =~ "Connector timeout"
      refute html_after =~ "Approved and fetched"
      refute html_after =~ "Approved and consumed"
      assert has_element?(view, "#attach-snapshot-panel[phx-hook='ScrollIntoView']")
      assert has_element?(view, "#attach-snapshot-form")
    end

    test "already-expired pending decision sweeps automatically on load without relying on JS",
         %{conn: conn} do
      %{run: run, plan_rev: rev} = seed_project_and_run()
      task = insert_task!(run, rev, %{logical_key: "expired_on_load_check", status: "ready"})

      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: task.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          resource: ado_resource(),
          agent_rationale: "Already past expiry before page load"
        })

      past_expiry = DateTime.add(Validations.utc_now_usec(), -30, :second)

      Repo.update_all(
        from(d in PendingDecision, where: d.id == ^decision.id),
        set: [expires_at: past_expiry]
      )

      {:ok, view, html} = live(conn, "/runs/#{run.id}/permissions")

      assert Repo.get!(PendingDecision, decision.id).status == "expired"
      assert Repo.get!(Task, task.id).status == "blocked"
      refute has_element?(view, "#pending-decision-#{decision.id}")
      assert has_element?(view, "#history-decision-#{decision.id}")
      assert has_element?(view, "#history-attach-snapshot-#{decision.id}")
      assert html =~ "0 pending"
    end

    test "CountdownTimer decision_expired expires live rows, requires live authz, preserves snapshot form inputs, and keeps bindings <details> open",
         %{conn: conn} do
      %{run: run, plan_rev: rev} = seed_project_and_run()
      task = insert_task!(run, rev, %{logical_key: "expiring_check", status: "ready"})

      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: task.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          resource: ado_resource(),
          agent_rationale: "Expiring approval request"
        })

      {:ok, view, _html} = live(conn, "/runs/#{run.id}/permissions")

      assert has_element?(
               view,
               "#countdown-#{decision.id}[phx-hook='CountdownTimer'][data-expired-event='decision_expired']"
             )

      # Open #pending-bindings-<id> details and verify typing a note does NOT collapse it
      open_bindings_html =
        view |> element("#pending-bindings-summary-#{decision.id}") |> render_click()

      assert open_bindings_html =~ ~r/<details[^>]*id="pending-bindings-#{decision.id}"[^>]*open/

      after_note_html =
        view
        |> form("#decision-note-form-#{decision.id}", %{
          "decision_note" => "Inspecting full digests"
        })
        |> render_change()

      assert after_note_html =~ ~r/<details[^>]*id="pending-bindings-#{decision.id}"[^>]*open/

      # Open snapshot panel and type values (synced via phx-change)
      render_click(view, "open_snapshot_form", %{"run_id" => run.id, "decision_id" => decision.id})

      assert has_element?(view, "#attach-snapshot-panel[phx-hook='ScrollIntoView']")
      assert has_element?(view, "#snapshot-name.beam-field")
      assert has_element?(view, "#snapshot-path.beam-field")
      assert has_element?(view, "#snapshot-sha256.beam-field")
      assert has_element?(view, "#snapshot-notes.beam-field")
      refute has_element?(view, "#attach-snapshot-form input[class*='focus:outline-none']")

      view
      |> form("#attach-snapshot-form", %{
        "name" => "preserved_snapshot",
        "path" => "/snapshots/preserved.json",
        "notes" => "Do not wipe on live update"
      })
      |> render_change()

      # Advance decision past expiry after mount, then trigger CountdownTimer decision_expired
      past_expiry = DateTime.add(Validations.utc_now_usec(), -30, :second)

      Repo.update_all(
        from(d in PendingDecision, where: d.id == ^decision.id),
        set: [expires_at: past_expiry]
      )

      html_after_expiry = render_click(view, "decision_expired", %{"id" => decision.id})

      assert Repo.get!(PendingDecision, decision.id).status == "expired"
      refute has_element?(view, "#pending-decision-#{decision.id}")
      assert has_element?(view, "#history-decision-#{decision.id}")
      assert html_after_expiry =~ ~s(value="preserved_snapshot")
      assert html_after_expiry =~ ~s(value="/snapshots/preserved.json")
      assert html_after_expiry =~ ~s(value="Do not wipe on live update")

      # Verify decision_expired enforces Auth.authorize! after token rotation (0 DB mutation)
      {:ok, decision2} =
        Approvals.create_request(%{
          run_id: run.id,
          decision_kind: "scope_expansion",
          agent_rationale: "Rotate token before expiry event"
        })

      {:ok, auth_view, _} = live(conn, "/runs/#{run.id}/permissions")

      Repo.update_all(
        from(d in PendingDecision, where: d.id == ^decision2.id),
        set: [expires_at: past_expiry]
      )

      {:ok, _} = LocalSession.rotate_token()

      assert {:error, {:redirect, %{to: "/unlock", flash: flash_token}}} =
               render_click(auth_view, "decision_expired", %{"id" => decision2.id})

      assert is_binary(flash_token)
      assert Repo.get!(PendingDecision, decision2.id).status == "pending"
    end

    test "non-fetch pending decision hides fetch-only rows, labels nil worker_profile as Orchestrator / Policy, and submits decision_note directly without debounce loss",
         %{conn: conn} do
      %{run: run} = seed_project_and_run()

      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          decision_kind: "scope_expansion",
          agent_rationale: "Expand check scope to cover billing module"
        })

      {:ok, view, html} = live(conn, "/runs/#{run.id}/permissions")

      assert html =~ "Orchestrator / Policy"
      refute html =~ "What leaves the machine"
      refute html =~ "What the test receives"
      assert has_element?(view, "#decision-note-#{decision.id}.beam-field")

      # Submit decision_note directly via form submitter WITHOUT prior render_change (proves zero debounce drop!)
      html_after =
        view
        |> form("#decision-note-form-#{decision.id}", %{
          "decision_note" => "Approved narrowed scope for billing"
        })
        |> put_submitter("#approve-once-#{decision.id}")
        |> render_submit()

      assert Repo.get!(PendingDecision, decision.id).decision_note ==
               "Approved narrowed scope for billing"

      assert html_after =~ "Approved narrowed scope for billing"
    end
  end

  # ===========================================================================
  # 2. ReviewLive (M7 / M8)
  # ===========================================================================

  describe "ReviewLive (M7 / M8)" do
    test "shows baseline FAIL -> candidate PASS matrix with Valid badge, diff viewer, and flips to Invalidated + disables/rejects publish on candidate drift",
         %{conn: conn, tmp_data_dir: tmp_data_dir} do
      fixture = GitFixture.create_bug_fixture()
      mirror_path = Path.join(tmp_data_dir, "review_mirror.git")

      on_exit(fn -> GitFixture.cleanup(fixture) end)

      # Commit fix on working repo, push to bare origin, sync mirror
      fixed_source = """
      defmodule FixturePricing do
        def apply_discount(cents, pct) when is_integer(cents) and is_integer(pct) do
          if pct > 0, do: cents - div(cents * pct, 100), else: cents
        end
      end
      """

      {:ok, cand_sha} =
        GitFixture.commit_files(
          fixture.work_path,
          %{"lib/pricing.ex" => fixed_source},
          "Fix off-by-one discount bug"
        )

      {:ok, _} =
        CLI.run_in_repo(fixture.work_path, ["push", "origin", fixture.default_branch],
          read_only: false
        )

      {:ok, ^mirror_path} = Mirror.ensure_mirror(fixture.bare_path, mirror_path)

      frozen_digest = Validations.sha256_hex("frozen_pricing_reproducer_v1")

      named_checks = [
        %{
          "name" => "pricing_reproducer",
          "command" => ["elixir", "test/reproducer.exs"],
          "runner_profile" => "ex_sandbox_bwrap_offline",
          "preapproved_offline" => true
        }
      ]

      %{project: project, run: run, plan_rev: rev} =
        seed_project_and_run(
          repo_url: fixture.bare_path,
          local_mirror_path: mirror_path,
          default_branch: fixture.default_branch,
          named_checks: named_checks,
          base_commit_sha: fixture.base_sha,
          head_commit_sha: fixture.base_sha,
          candidate_commit_sha: cand_sha,
          frozen_reproducer_digest: frozen_digest,
          pr_automation_reaches_prod: "no"
        )

      {:ok, _} = Mirror.init_run_branch(mirror_path, run.id, cand_sha)

      repro_task =
        insert_task!(run, rev, %{
          kind: "reproduce",
          check_name: "pricing_reproducer",
          status: "completed",
          finding_status: "accepted_confirmed"
        })

      repro_att =
        insert_attempt!(run, repro_task, %{
          base_commit_sha: fixture.base_sha,
          result_commit_sha: fixture.base_sha
        })

      _baseline_ev =
        insert_evidence!(project, run, repro_task, repro_att, %{
          check_name: "pricing_reproducer",
          evidence_kind: "reproduction_failure",
          commit_sha: fixture.base_sha,
          assertions_passed: false,
          summary_redacted: "FAIL: expected 900, got 899",
          structured_payload_json:
            Jason.encode!(%{"check_name" => "pricing_reproducer", "passed" => false})
        })

      _edit_task =
        insert_task!(run, rev, %{
          kind: "edit",
          write_paths_json: ["lib/pricing.ex"],
          status: "completed",
          finding_status: "accepted_confirmed"
        })

      verify_task =
        insert_task!(run, rev, %{
          kind: "verify",
          check_name: "pricing_reproducer",
          status: "completed",
          finding_status: "accepted_confirmed"
        })

      verify_att =
        insert_attempt!(run, verify_task, %{
          base_commit_sha: cand_sha,
          result_commit_sha: cand_sha
        })

      cand_ev =
        insert_evidence!(project, run, verify_task, verify_att, %{
          check_name: "pricing_reproducer",
          evidence_kind: "verification_check",
          commit_sha: cand_sha,
          assertions_passed: true,
          summary_redacted: "PASS: apply_discount(1000, 10) == 900",
          structured_payload_json:
            Jason.encode!(%{"check_name" => "pricing_reproducer", "passed" => true})
        })

      {:ok, view, html} = live(conn, "/runs/#{run.id}/review")

      # Baseline vs Candidate SHAs, run branch, Baseline FAIL -> Candidate PASS, Valid badge, diff viewer
      assert html =~ fixture.base_sha
      assert html =~ cand_sha
      assert html =~ "refs/beam/runs/#{run.id}"
      assert html =~ "Baseline FAIL"
      assert html =~ "Candidate PASS"
      assert html =~ "Valid"
      assert html =~ "lib/pricing.ex"
      assert html =~ "All changed files within reserved write paths"
      assert has_element?(view, "#bounded-diff-viewer")
      refute has_element?(view, "#open-publish-modal-btn[disabled]")

      # Mutate candidate commit (drift!) -> broadcasts PubSub event to ReviewLive
      {:ok, _drift_res} = Budget.on_candidate_commit_changed(run.id, @drifted_sha)

      drifted_html = render(view)
      assert drifted_html =~ "Invalidated"
      assert drifted_html =~ "invalidated_commit_changed"
      assert has_element?(view, "#open-publish-modal-btn[disabled]")

      # Forged publish event using stale digest / stale candidate is rejected server-side
      rejected_html =
        render_click(view, "confirm_publish_draft_pr", %{
          "run_id" => run.id,
          "candidate_commit_sha" => cand_sha,
          "composite_binding_digest" => cand_ev.composite_binding_digest,
          "target_branch" => "beam/run-drift",
          "request_id" => "forged-drift-#{Validations.uuid7()}"
        })

      assert rejected_html =~ "Draft PR publication rejected"
      assert FakeProvider.push_count() == 0
      assert FakeProvider.create_pr_count() == 0
    end

    test "read_only_mode = true renders Read-only PR Review banner and disables/rejects publish",
         %{
           conn: conn
         } do
      %{run: run} =
        seed_project_and_run(
          mode: "pr_review",
          read_only_mode: true,
          pr_ref: "PR #88",
          pr_automation_reaches_prod: "no"
        )

      {:ok, view, html} = live(conn, "/runs/#{run.id}/review")

      assert html =~ "Read-only PR Review — Publish disabled"
      assert has_element?(view, "#read-only-pr-banner")
      assert has_element?(view, "#deliver-local-branch-btn[disabled]")
      assert has_element?(view, "#open-publish-modal-btn[disabled]")
      refute has_element?(view, "#publish-draft-pr-form")

      # Forged publish event is rejected server-side
      forged_html =
        render_click(view, "confirm_publish_draft_pr", %{
          "run_id" => run.id,
          "candidate_commit_sha" => run.head_commit_sha,
          "target_branch" => "beam/forged-ro",
          "request_id" => "forged-ro-#{Validations.uuid7()}"
        })

      assert forged_html =~ "read-only PR review mode"
      assert FakeProvider.push_count() == 0
      assert FakeProvider.create_pr_count() == 0
    end

    test "pr_automation_reaches_prod = unknown blocks remote push (push_count == 0) and offers local-branch fallback",
         %{conn: conn} do
      %{project: project, run: run, plan_rev: rev} =
        seed_project_and_run(pr_automation_reaches_prod: "unknown")

      verify_task =
        insert_task!(run, rev, %{
          kind: "verify",
          status: "completed",
          finding_status: "accepted_confirmed"
        })

      verify_att = insert_attempt!(run, verify_task)
      ev = insert_evidence!(project, run, verify_task, verify_att, %{})

      {:ok, view, html} = live(conn, "/runs/#{run.id}/review")

      assert has_element?(view, "#safety-local-fallback-banner")
      assert html =~ "production_reachability_uncertain"
      assert html =~ "Local branch fallback active"
      assert has_element?(view, "#open-publish-modal-btn[disabled]")
      refute has_element?(view, "#deliver-local-branch-btn[disabled]")

      # Forged remote Draft PR publish is rejected with 0 remote pushes
      forged_html =
        render_click(view, "confirm_publish_draft_pr", %{
          "run_id" => run.id,
          "candidate_commit_sha" => run.candidate_commit_sha,
          "composite_binding_digest" => ev.composite_binding_digest,
          "target_branch" => "beam/safe-test",
          "request_id" => "forged-safety-#{Validations.uuid7()}"
        })

      assert forged_html =~ "Remote push blocked by safety policy"
      assert FakeProvider.push_count() == 0
      assert FakeProvider.create_pr_count() == 0

      # Local branch delivery works directly from #publish-draft-pr-form with live edited branch (zero debounce loss)
      local_html =
        view
        |> form("#publish-draft-pr-form", %{
          "target_branch" => "beam/custom-local-delivery"
        })
        |> put_submitter("#deliver-local-branch-btn")
        |> render_submit()

      assert local_html =~ "Delivered verified candidate"
      assert local_html =~ "refs/heads/beam/custom-local-delivery"
      assert has_element?(view, "#local-branch-delivered-banner")
      assert FakeProvider.push_count() == 0
    end

    test "Critical review controls unlock authorized FakeProvider Draft PR publish and idempotently restore PR link",
         %{conn: conn} do
      %{project: project, run: run, plan_rev: rev} =
        seed_project_and_run(
          risk_category: "critical",
          opus_turn_allowance: 2,
          opus_turns_spent: 2,
          opus_final_review_required: true,
          pr_automation_reaches_prod: "no"
        )

      now = Validations.utc_now_usec()

      for {decision_id, purpose, status, sha} <- [
            {"opus-strategy-1", "strategy", "spent", run.base_commit_sha},
            {"opus-final-review-1", "final_review", "expired_candidate_changed",
             run.head_commit_sha}
          ] do
        %BudgetReservation{}
        |> BudgetReservation.changeset(%{
          id: Validations.uuid7(),
          run_id: run.id,
          decision_id: decision_id,
          plan_revision: 1,
          purpose: purpose,
          status: status,
          model_id: "opus_5_5",
          requested_effort: "low",
          verified_effort: "low",
          candidate_commit_sha: sha,
          estimated_credits_micros: 200_000,
          reported_credits_micros: 180_000,
          dispatched_at: now,
          completed_at: now,
          expired_at: if(status == "expired_candidate_changed", do: now, else: nil)
        })
        |> Repo.insert!()
      end

      verify_task =
        insert_task!(run, rev, %{
          kind: "verify",
          status: "completed",
          finding_status: "accepted_confirmed"
        })

      verify_att = insert_attempt!(run, verify_task)
      ev = insert_evidence!(project, run, verify_task, verify_att, %{})

      {:ok, view, html} = live(conn, "/runs/#{run.id}/review")

      # Critical review unsatisfied with 0 Opus turns left -> publish disabled, human/budget controls shown
      assert has_element?(view, "#critical-review-controls")
      assert html =~ "0 Opus turns remaining"
      assert has_element?(view, "#open-publish-modal-btn[disabled]")

      # Increase Opus budget (+1 turn)
      after_budget_html =
        view
        |> element("#increase-opus-budget-btn")
        |> render_click()

      assert after_budget_html =~ "Increased Opus turn allowance by +1"
      assert Repo.get!(Run, run.id).opus_turn_allowance == 3

      # Record explicit human Critical review for exact candidate SHA via proper form submit
      assert has_element?(view, "#record-human-review-btn[type='submit']")
      assert has_element?(view, "label[for='human-review-note']")
      assert has_element?(view, "#human-review-note.beam-field")

      after_human_html =
        view
        |> form("#human-critical-review-form", %{
          "note" => "Reviewed diff, checks, and risk citations"
        })
        |> render_submit()

      assert after_human_html =~ "Recorded human Critical review approval"

      assert Repo.get!(Run, run.id).human_critical_review_candidate_sha ==
               run.candidate_commit_sha

      refute has_element?(view, "#open-publish-modal-btn[disabled]")

      # Open confirmation modal and verify immutable bindings, FocusModal hook, and PR title
      modal_html =
        view
        |> form("#publish-draft-pr-form")
        |> put_submitter("#open-publish-modal-btn")
        |> render_submit()

      assert has_element?(
               view,
               "#publish-pr-modal[phx-hook='FocusModal'][data-close-event='close_publish_modal']"
             )

      assert has_element?(
               view,
               "#publish-pr-modal-close-btn[data-modal-close][aria-label='Close modal']"
             )

      assert has_element?(view, "#publish-pr-modal-backdrop[phx-click='close_publish_modal']")
      assert has_element?(view, "#publish-pr-modal-pr-title")
      assert modal_html =~ run.id
      assert modal_html =~ run.candidate_commit_sha
      assert modal_html =~ ev.composite_binding_digest
      assert modal_html =~ "Beam:"

      # Confirm Draft PR publication against FakeProvider
      published_html =
        view
        |> element("#confirm-publish-draft-pr-btn")
        |> render_click()

      assert FakeProvider.push_count() == 1
      assert FakeProvider.create_pr_count() == 1
      assert published_html =~ "Draft PR #42"
      assert published_html =~ "https://fake-git.local/"
      assert has_element?(view, "#published-pr-banner")
      assert has_element?(view, "#published-pr-link")

      # Remounting ReviewLive restores exact PR #42 link idempotently without creating duplicates
      {:ok, remounted_view, remounted_html} = live(conn, "/runs/#{run.id}/review")
      assert has_element?(remounted_view, "#published-pr-banner")
      assert remounted_html =~ "Draft PR #42"
      assert remounted_html =~ "/pull/42"

      # Re-submitting publish with a new request_id hits idempotency_key restore (create_pr_count stays 1!)
      restore_html =
        render_click(remounted_view, "confirm_publish_draft_pr", %{
          "run_id" => run.id,
          "candidate_commit_sha" => run.candidate_commit_sha,
          "composite_binding_digest" => ev.composite_binding_digest,
          "target_branch" => "beam/run-#{String.slice(run.id, 0, 8)}",
          "base_branch" => project.default_branch,
          "request_id" => "restore-idemp-#{Validations.uuid7()}"
        })

      assert restore_html =~ "Restored existing Draft PR #42"
      assert FakeProvider.create_pr_count() == 1
    end

    test "candidate drift renders top role=alert banner, tags older PR Outdated, preserves cleared form inputs, and modal displays custom PR title",
         %{conn: conn} do
      %{project: project, run: run, plan_rev: rev} =
        seed_project_and_run(pr_automation_reaches_prod: "no")

      verify_task =
        insert_task!(run, rev, %{
          kind: "verify",
          status: "completed",
          finding_status: "accepted_confirmed"
        })

      verify_att = insert_attempt!(run, verify_task)
      _ev = insert_evidence!(project, run, verify_task, verify_att, %{})

      {:ok, view, _html} = live(conn, "/runs/#{run.id}/review")

      # Before drift: all gates satisfied, so no top alert banner
      refute has_element?(view, "#review-gate-alert-banner")

      # Submitting #publish-draft-pr-form opens the FocusModal confirmation displaying custom @pr_title
      modal_html =
        view
        |> form("#publish-draft-pr-form", %{
          "target_branch" => "beam/custom-branch",
          "base_branch" => "main",
          "pr_title" => "Fix checkout discount off-by-one"
        })
        |> render_submit()

      assert has_element?(view, "#publish-pr-modal[phx-hook='FocusModal']")
      assert modal_html =~ "Fix checkout discount off-by-one"

      # Backdrop click closes modal cleanly, then re-open via form submitter
      view |> element("#publish-pr-modal-backdrop") |> render_click()
      refute has_element?(view, "#publish-pr-modal")

      view
      |> form("#publish-draft-pr-form")
      |> put_submitter("#open-publish-modal-btn")
      |> render_submit()

      assert has_element?(view, "#publish-pr-modal")

      # Confirm Draft PR publication on current candidate
      published_html =
        view
        |> element("#confirm-publish-draft-pr-btn")
        |> render_click()

      assert published_html =~ "Published"
      refute published_html =~ "Outdated — published for older commit"

      # Clear target_branch and pr_title before a live :run_event drift arrives
      view
      |> form("#publish-draft-pr-form", %{
        "target_branch" => "",
        "base_branch" => "main",
        "pr_title" => ""
      })
      |> render_change()

      # Trigger candidate drift -> broadcasts :run_event to ReviewLive
      {:ok, _} = Budget.on_candidate_commit_changed(run.id, @drifted_sha)

      drifted_html = render(view)
      assert has_element?(view, "#review-gate-alert-banner[role='alert']")
      assert has_element?(view, "#review-gate-alert-banner a[href='#publish-gates-section']")

      assert drifted_html =~
               "Outdated — published for older commit #{String.slice(@cand_sha, 0, 7)}"

      assert has_element?(view, "#publish-target-branch[value='']")
      assert has_element?(view, "#publish-pr-title[value='']")
    end

    test "write-path compliance warns Unreserved when reservations are empty and accepts valid renames via raw_paths",
         %{conn: conn} do
      # Case 1: Writable run with changed files and ZERO write reservations -> :warn / Unreserved
      %{project: project1, run: run1, plan_rev: rev1} = seed_project_and_run()

      diff_task1 =
        insert_task!(run1, rev1, %{
          kind: "investigate",
          status: "completed",
          finding_status: "accepted_confirmed"
        })

      diff_att1 = insert_attempt!(run1, diff_task1)

      _diff_ev1 =
        insert_evidence!(project1, run1, diff_task1, diff_att1, %{
          evidence_kind: "diff_measurement",
          source_ref: "diff:unreserved",
          assertions_passed: nil,
          structured_payload_json:
            Jason.encode!(%{
              "changed_files" => [%{"status" => "M", "path" => "lib/unreserved.ex"}]
            })
        })

      {:ok, view1, html1} = live(conn, "/runs/#{run1.id}/review")
      assert html1 =~ "No write reservations"
      assert html1 =~ "Unreserved"
      assert has_element?(view1, "#unreserved-write-paths-warning")
      refute html1 =~ "All changed files within reserved write paths"

      # Case 2: Valid rename where both old & new raw_paths are reserved -> Reserved (NOT Out of bounds)
      %{project: project2, run: run2, plan_rev: rev2} = seed_project_and_run()

      _edit_task2 =
        insert_task!(run2, rev2, %{
          kind: "edit",
          write_paths_json: ["lib/old_name.ex", "lib/new_name.ex"],
          status: "completed",
          finding_status: "accepted_confirmed"
        })

      diff_task2 =
        insert_task!(run2, rev2, %{
          kind: "investigate",
          status: "completed",
          finding_status: "accepted_confirmed"
        })

      diff_att2 = insert_attempt!(run2, diff_task2)

      _diff_ev2 =
        insert_evidence!(project2, run2, diff_task2, diff_att2, %{
          evidence_kind: "diff_measurement",
          source_ref: "diff:rename",
          assertions_passed: nil,
          structured_payload_json:
            Jason.encode!(%{
              "changed_files" => [
                %{
                  "status" => "R100",
                  "path" => "lib/old_name.ex -> lib/new_name.ex",
                  "raw_paths" => ["lib/old_name.ex", "lib/new_name.ex"]
                }
              ]
            })
        })

      {:ok, _view2, html2} = live(conn, "/runs/#{run2.id}/review")
      assert html2 =~ "All changed files within reserved write paths"
      assert html2 =~ "Reserved"
      refute html2 =~ "Out of bounds"
    end

    test "Critical read-only PR review satisfies Gate 3 on human sign-off, rejects nil digest on publish, and blocks unsafe PR URLs",
         %{conn: conn} do
      # 1. Critical read-only PR review satisfies Gate 3 against head_commit_sha
      %{run: ro_run} =
        seed_project_and_run(
          mode: "pr_review",
          read_only_mode: true,
          risk_category: "critical",
          opus_turn_allowance: 1,
          opus_turns_spent: 1,
          opus_final_review_required: true,
          candidate_commit_sha: nil,
          head_commit_sha: @head_sha,
          pr_ref: "PR #501"
        )

      {:ok, ro_view, ro_html} = live(conn, "/runs/#{ro_run.id}/review")
      assert has_element?(ro_view, "#critical-review-controls")
      assert ro_html =~ "Required"

      signed_html =
        ro_view
        |> form("#human-critical-review-form", %{"note" => "Audited read-only critical PR diff"})
        |> render_submit()

      assert signed_html =~ "Recorded human Critical review approval"
      assert signed_html =~ "Satisfied"

      assert signed_html =~
               "Human Critical review recorded for exact commit #{String.slice(@head_sha, 0, 7)}"

      refute has_element?(ro_view, "#critical-review-controls")
      assert has_element?(ro_view, "#open-publish-modal-btn[disabled]")

      # 2. Writable run: nil/blank composite_binding_digest is rejected when live_digest is present,
      #    and unsafe @published_pr.url is NOT rendered as <a href=...>
      %{project: project, run: w_run, plan_rev: rev} =
        seed_project_and_run(pr_automation_reaches_prod: "no")

      verify_task =
        insert_task!(w_run, rev, %{
          kind: "verify",
          status: "completed",
          finding_status: "accepted_confirmed"
        })

      verify_att = insert_attempt!(w_run, verify_task)
      _ev = insert_evidence!(project, w_run, verify_task, verify_att, %{})

      {:ok, w_view, _} = live(conn, "/runs/#{w_run.id}/review")

      nil_digest_html =
        render_click(w_view, "confirm_publish_draft_pr", %{
          "run_id" => w_run.id,
          "candidate_commit_sha" => w_run.candidate_commit_sha,
          "target_branch" => "beam/missing-digest",
          "request_id" => "nil-digest-#{Validations.uuid7()}"
        })

      assert nil_digest_html =~ "composite binding digest is missing or drifted"
      assert FakeProvider.push_count() == 0
      assert FakeProvider.create_pr_count() == 0

      # Seed an ExternalAction with an unsafe javascript: PR URL -> must render as <code>, NEVER <a href>
      now = Validations.utc_now_usec()

      {:ok, pub_decision} =
        Approvals.create_request(%{
          run_id: w_run.id,
          decision_kind: "git_publish_pr",
          agent_rationale: "Seed publish decision for unsafe PR URL rendering test"
        })

      %ExternalAction{}
      |> ExternalAction.changeset(%{
        id: Validations.uuid7(),
        run_id: w_run.id,
        pending_decision_id: pub_decision.id,
        action_kind: "git_create_pr",
        idempotency_key: Validations.sha256_hex("unsafe-pr-url-test"),
        provider_name: "fake_provider",
        candidate_commit_sha: w_run.candidate_commit_sha,
        status: "succeeded",
        external_ref: "javascript:alert(1)",
        target_params_json:
          Jason.encode!(%{
            "pr_id" => "pr-unsafe-1",
            "pr_number" => 999,
            "pr_url" => "javascript:alert(1)",
            "head_branch" => "beam/unsafe-url",
            "base_branch" => "main",
            "head_sha" => w_run.candidate_commit_sha
          }),
        dispatched_at: now,
        completed_at: now
      })
      |> Repo.insert!()

      {:ok, unsafe_view, unsafe_html} = live(conn, "/runs/#{w_run.id}/review")
      assert has_element?(unsafe_view, "code#published-pr-link")
      refute has_element?(unsafe_view, "a#published-pr-link")
      refute unsafe_html =~ ~s|href="javascript:alert(1)"|
    end
  end

  # ===========================================================================
  # 3. HistoryLive (M7)
  # ===========================================================================

  describe "HistoryLive (M7)" do
    test "filters run archive by project, risk category, status, and goal/PR query", %{conn: conn} do
      now = Validations.utc_now_usec()

      %{project: proj_alpha, run: run1} =
        seed_project_and_run(
          project_name: "alpha-checkout",
          goal: "Optimize checkout pool sizing",
          pr_ref: "PR #101",
          risk_category: "critical",
          status: "completed",
          opus_turns_spent: 1,
          credits_reported_total_micros: 450_000,
          completed_at: now
        )

      %{project: proj_beta, run: run2} =
        seed_project_and_run(
          project_name: "beta-billing",
          goal: "Investigate invoice rounding bug",
          risk_category: "routine",
          status: "failed",
          credits_reported_total_micros: 120_000,
          completed_at: now
        )

      {:ok, view, html} = live(conn, "/history")

      assert html =~ "alpha-checkout"
      assert html =~ "beta-billing"
      assert html =~ "0.4500 cr"
      assert html =~ "1 / 2"
      assert has_element?(view, "#history-run-row-#{run1.id}")
      assert has_element?(view, "#history-run-row-#{run2.id}")

      # Filter by project_id
      view
      |> form("#history-filter-form", %{
        "project_id" => proj_alpha.id,
        "query" => "",
        "risk_category" => "",
        "status" => ""
      })
      |> render_change()

      assert has_element?(view, "#history-run-row-#{run1.id}")
      refute has_element?(view, "#history-run-row-#{run2.id}")

      # Filter by status = failed
      view
      |> form("#history-filter-form", %{
        "project_id" => "",
        "query" => "",
        "risk_category" => "",
        "status" => "failed"
      })
      |> render_change()

      refute has_element?(view, "#history-run-row-#{run1.id}")
      assert has_element?(view, "#history-run-row-#{run2.id}")

      # Filter by risk = critical and query = PR #101
      view
      |> form("#history-filter-form", %{
        "project_id" => "",
        "query" => "PR #101",
        "risk_category" => "critical",
        "status" => ""
      })
      |> render_change()

      assert has_element?(view, "#history-run-row-#{run1.id}")
      refute has_element?(view, "#history-run-row-#{run2.id}")

      # Filter by project_beta + reset
      view
      |> form("#history-filter-form", %{
        "project_id" => proj_beta.id,
        "query" => "invoice",
        "risk_category" => "routine",
        "status" => ""
      })
      |> render_change()

      assert has_element?(view, "#history-run-row-#{run2.id}")
      refute has_element?(view, "#history-run-row-#{run1.id}")

      view |> element("#clear-history-filters-btn") |> render_click()
      assert has_element?(view, "#history-run-row-#{run1.id}")
      assert has_element?(view, "#history-run-row-#{run2.id}")
    end

    test "shows Applicable vs Invalidated after project check definition changes and reruns selected checks into a new run without mutating history",
         %{conn: conn, operator: operator} do
      now = Validations.utc_now_usec()

      initial_checks = [
        %{
          "name" => "pricing_check",
          "command" => ["mix", "test", "test/pricing_test.exs"],
          "runner_profile" => "ex_sandbox_bwrap_offline",
          "preapproved_offline" => true
        }
      ]

      %{project: project, run: hist_run, plan_rev: rev} =
        seed_project_and_run(
          project_name: "history-pricing",
          named_checks: initial_checks,
          status: "completed",
          completed_at: now
        )

      verify_task =
        insert_task!(hist_run, rev, %{
          kind: "verify",
          check_name: "pricing_check",
          status: "completed",
          finding_status: "accepted_confirmed"
        })

      verify_att = insert_attempt!(hist_run, verify_task)

      ev =
        insert_evidence!(project, hist_run, verify_task, verify_att, %{
          check_name: "pricing_check"
        })

      # Before project check change -> historical evidence is Applicable
      {:ok, _view_before, html_before} = live(conn, "/history/#{hist_run.id}")
      assert html_before =~ "Applicable"
      assert html_before =~ "history-evidence-#{ev.id}"
      refute html_before =~ "policy_version_changed"

      # Update project check definition (changes command and bumps policy_version)
      updated_checks = [
        %{
          "name" => "pricing_check",
          "command" => ["mix", "test", "test/pricing_test.exs", "--seed", "0"],
          "runner_profile" => "ex_sandbox_bwrap_offline",
          "preapproved_offline" => true
        }
      ]

      {:ok, _updated_project} =
        Projects.update_project(project, %{named_checks_json: updated_checks}, operator)

      # Remount HistoryLive :show -> evidence now shows Invalidated with exact drift reason
      {:ok, view_after, html_after} = live(conn, "/history/#{hist_run.id}")
      assert html_after =~ "Invalidated"
      assert html_after =~ "policy_version_changed"
      assert html_after =~ "check_definition_changed"

      # Script FakeRunner so any RunServer-claimed verification succeeds cleanly
      FakeRunner.script_outcome("pricing_check", fn _spec ->
        %{status: :passed, exit_code: 0, stdout: "PASS rerun\n", stderr: ""}
      end)

      # Switch rerun form to newer named snapshot (renders snapshot inputs), then submit scoped rerun
      view_after
      |> form("#rerun-checks-form", %{
        "check_names" => ["pricing_check"],
        "input_mode" => "new_snapshot"
      })
      |> render_change()

      assert has_element?(view_after, "#rerun-new-snapshot-fields")

      rerun_html =
        view_after
        |> form("#rerun-checks-form", %{
          "check_names" => ["pricing_check"],
          "input_mode" => "new_snapshot",
          "snapshot_name" => "pricing_snapshot_v2",
          "snapshot_path" => "/snapshots/pricing_v2.json"
        })
        |> render_submit()

      assert has_element?(view_after, "#rerun-launched-banner")
      assert rerun_html =~ "New verification run launched"

      # Leave teardown to on_exit. Killing a worker holding the shared SQLite
      # connection here invalidates the sandbox before these assertions run.
      all_runs = Runs.list_runs(project_id: project.id)
      assert length(all_runs) == 2

      new_run = Enum.find(all_runs, &(&1.id != hist_run.id))
      assert new_run != nil
      assert new_run.goal =~ "pricing_check"
      assert new_run.data_sources_json =~ "pricing_snapshot_v2"

      new_sources = Jason.decode!(new_run.data_sources_json)

      assert Enum.any?(new_sources, fn s ->
               s["name"] == "pricing_snapshot_v2" and
                 s["host_path"] == "/snapshots/pricing_v2.json" and
                 s["path"] == "/snapshots/pricing_v2.json"
             end)

      new_tasks = Repo.all(from t in Task, where: t.run_id == ^new_run.id)
      assert [%{kind: "verify", check_name: "pricing_check"}] = new_tasks

      # Assert historical run and its evidence remain completely immutable
      reloaded_hist = Repo.get!(Run, hist_run.id)
      assert reloaded_hist.status == "completed"
      assert reloaded_hist.data_sources_json == hist_run.data_sources_json
      assert reloaded_hist.candidate_commit_sha == hist_run.candidate_commit_sha

      reloaded_ev = Repo.get!(EvidenceItem, ev.id)
      assert reloaded_ev.composite_binding_digest == ev.composite_binding_digest
      assert reloaded_ev.applicability_status == "valid"
      assert reloaded_ev.policy_version == 1
    end

    test "persists filters in URL params via push_patch, restores from URL query, and paginates at 20 runs per page",
         %{conn: conn} do
      now = Validations.utc_now_usec()

      %{project: proj, run: target_run} =
        seed_project_and_run(
          project_name: "url-filter-proj",
          goal: "CriticalTargetRun checkout audit",
          risk_category: "critical",
          status: "completed",
          completed_at: now
        )

      for idx <- 1..21 do
        %Run{}
        |> Run.changeset(%{
          id: Validations.uuid7(),
          project_id: proj.id,
          mode: "bug_fix",
          goal: "Routine archive run #{idx}",
          read_only_mode: false,
          base_commit_sha: @base_sha,
          head_commit_sha: @head_sha,
          candidate_commit_sha: @cand_sha,
          run_branch: "refs/beam/runs/paginated-#{idx}",
          environment_digest: @env_digest,
          data_sources_json: [],
          status: "completed",
          risk_category: "routine",
          opus_turn_allowance: 0,
          opus_turns_spent: 0,
          opus_turns_reserved: 0,
          opus_final_review_required: false,
          credit_limit_micros: 5_000_000,
          credits_reported_total_micros: 0,
          time_limit_sec: 3600,
          deadline_at: DateTime.add(now, 3600, :second),
          policy_version_snapshot: proj.policy_version,
          started_at: now,
          completed_at: now
        })
        |> Repo.insert!()
      end

      {:ok, view, html} = live(conn, "/history")
      assert html =~ "Showing 1–20 of 22 run(s) · Page 1 of 2"
      assert has_element?(view, "#history-next-page")
      assert has_element?(view, "#history-prev-page-disabled")

      # Paginate to page 2
      page2_html = view |> element("#history-next-page") |> render_click()
      assert_patch(view, "/history?page=2")
      assert page2_html =~ "Showing 21–22 of 22 run(s) · Page 2 of 2"
      assert has_element?(view, "#history-prev-page")

      # Filtering updates URL params via push_patch
      view
      |> form("#history-filter-form", %{
        "project_id" => proj.id,
        "query" => "CriticalTargetRun",
        "risk_category" => "critical",
        "status" => "completed"
      })
      |> render_change()

      assert_patch(
        view,
        "/history?project_id=#{proj.id}&query=CriticalTargetRun&risk=critical&status=completed"
      )

      assert has_element?(view, "#history-run-row-#{target_run.id}")

      # Direct mount with URL query params restores exact filter state
      {:ok, direct_view, direct_html} =
        live(conn, "/history?risk=critical&query=CriticalTargetRun")

      assert has_element?(direct_view, "#history-run-row-#{target_run.id}")
      assert direct_html =~ "Showing 1–1 of 1 run(s)"
      assert direct_html =~ ~s(value="CriticalTargetRun")
    end

    test "shows inline active-slot warning and keeps historical archive rows untouched while previewing new_snapshot rerun compatibility",
         %{conn: conn} do
      now = Validations.utc_now_usec()

      %{project: project, run: hist_run, plan_rev: rev} =
        seed_project_and_run(
          project_name: "hypothetical-preview-proj",
          status: "completed",
          completed_at: now
        )

      verify_task =
        insert_task!(hist_run, rev, %{
          kind: "verify",
          check_name: "checkout_regression",
          status: "completed",
          finding_status: "accepted_confirmed"
        })

      verify_att = insert_attempt!(hist_run, verify_task)

      ev =
        insert_evidence!(project, hist_run, verify_task, verify_att, %{
          check_name: "checkout_regression"
        })

      # Seed an active running run so @active_run_summary occupies the single-run slot
      %{run: active_run} =
        seed_project_and_run(
          project_name: "active-slot-holder",
          status: "running"
        )

      {:ok, view, html} = live(conn, "/history/#{hist_run.id}")

      # Inline active-slot notice shown above Launch Scoped Check Rerun
      assert has_element?(view, "#rerun-active-slot-warning")
      assert html =~ "Single active run slot currently occupied"
      assert html =~ String.slice(active_run.id, 0, 8)
      assert has_element?(view, "#evidence-applicability-section")
      assert html =~ "1 Applicable"
      assert html =~ "0 Invalidated"
      refute has_element?(view, "#hypothetical-rerun-compatibility-preview")

      # Switch rerun inputs to "new_snapshot" -> shows separate Hypothetical Rerun Compatibility Preview
      # WITHOUT turning the historical archive rows red / Invalidated!
      preview_html =
        view
        |> form("#rerun-checks-form", %{
          "check_names" => ["checkout_regression"],
          "input_mode" => "new_snapshot"
        })
        |> render_change()

      assert has_element?(view, "#hypothetical-rerun-compatibility-preview")
      assert preview_html =~ "Hypothetical Rerun Compatibility Preview"
      assert preview_html =~ "Preview only · Archive unchanged"
      assert preview_html =~ "Would require rerun"
      assert has_element?(view, "#history-evidence-#{ev.id}")
      # Historical archive header badges remain 1 Applicable / 0 Invalidated
      assert preview_html =~ "1 Applicable"
      assert preview_html =~ "0 Invalidated"
    end

    test "SQL search escapes LIKE wildcards accurately and :show ignores unrelated run_summary_updated broadcasts",
         %{conn: conn} do
      now = Validations.utc_now_usec()

      %{run: run_pct} =
        seed_project_and_run(
          project_name: "like-escape-proj",
          goal: "Fix 100% discount_rate edge case",
          status: "completed",
          completed_at: now
        )

      %{run: run_other} =
        seed_project_and_run(
          project_name: "ordinary-proj",
          goal: "Fix regular checkout rounding",
          status: "completed",
          completed_at: now
        )

      {:ok, index_view, _} = live(conn, "/history")

      # Literal "%" in query must ONLY match run_pct (not act as an unescaped SQL wildcard matching run_other!)
      index_view
      |> form("#history-filter-form", %{
        "project_id" => "",
        "query" => "100%",
        "risk_category" => "",
        "status" => ""
      })
      |> render_change()

      assert has_element?(index_view, "#history-run-row-#{run_pct.id}")
      refute has_element?(index_view, "#history-run-row-#{run_other.id}")

      # On :show for run_pct, receiving an unrelated :run_summary_updated stays stable on run_pct
      {:ok, show_view, _} = live(conn, "/history/#{run_pct.id}")

      send(
        show_view.pid,
        {:run_summary_updated, %{run_id: run_other.id, seq: 99, event_type: "run_completed"}}
      )

      show_html = render(show_view)
      assert show_html =~ "Fix 100% discount_rate edge case"
      refute show_html =~ "Fix regular checkout rounding"
    end
  end
end
