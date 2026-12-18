defmodule BeamWeb.SetupNewRunAndRunLiveTest do
  use BeamWeb.ConnCase, async: false

  import Ecto.Query

  alias Beam.{Approvals, Events, Projects, Repo, Runs, RunSupervisor, Scheduler}
  alias Beam.ACP.FakePeer
  alias Beam.Auth.LocalSession

  alias Beam.Schemas.{
    ArtifactRecord,
    CreditLedgerEntry,
    EvidenceItem,
    Project,
    Run,
    Task,
    TaskAttempt,
    Validations
  }

  alias Beam.TestSupport.GitFixture
  alias Beam.Workers.WorkerServer
  alias Beam.Workflow.RevisionEngine

  @base_sha String.duplicate("a", 40)
  @head_sha String.duplicate("b", 40)
  @env_digest String.duplicate("e", 64)

  setup %{conn: conn} do
    orig_state_dir = Application.get_env(:beam, :state_dir)
    orig_data_dir = Application.get_env(:beam, :data_dir)
    orig_sandbox_runner = Application.get_env(:beam, :sandbox_runner)

    uniq = System.unique_integer([:positive, :monotonic])
    tmp_root = Path.join(System.tmp_dir!(), "beam_live_ui_#{uniq}")
    tmp_state = Path.join(tmp_root, "state")
    tmp_data = Path.join(tmp_root, "data")
    File.mkdir_p!(tmp_state)
    File.mkdir_p!(tmp_data)

    Application.put_env(:beam, :state_dir, tmp_state)
    Application.put_env(:beam, :data_dir, tmp_data)
    {:ok, _} = LocalSession.ensure_initialized(tmp_state)

    on_exit(fn ->
      stop_all_run_servers()
      Application.put_env(:beam, :state_dir, orig_state_dir)
      Application.put_env(:beam, :data_dir, orig_data_dir)
      Application.put_env(:beam, :sandbox_runner, orig_sandbox_runner)
      File.rm_rf(tmp_root)
    end)

    %{conn: authed_conn, operator: operator} = register_and_log_in_operator(%{conn: conn})

    %{
      conn: authed_conn,
      operator: operator,
      state_dir: tmp_state,
      data_dir: tmp_data
    }
  end

  # ---------------------------------------------------------------------------
  # 1. SetupLive: Project Registry CRUD & Live Preflight Panel
  # ---------------------------------------------------------------------------

  describe "SetupLive CRUD and preflight" do
    test "manages projects, bumps policy_version, and renders fail-closed sandbox notice",
         %{conn: conn} do
      fixture = GitFixture.create_repo()
      on_exit(fn -> GitFixture.cleanup(fixture) end)

      {:ok, view, html} = live(conn, ~p"/setup")
      assert has_element?(view, "h1", "Projects")
      assert html =~ "FakePeer"
      assert html =~ "Prohibited (fail-closed)"

      named_checks =
        Jason.encode!([
          %{
            "name" => "unit_fast",
            "command" => "mix test",
            "runner_profile" => "ex_sandbox_bwrap_offline",
            "preapproved_offline" => true
          }
        ])

      connectors =
        Jason.encode!([
          %{
            "connector" => "azure_devops",
            "organization" => "Demo",
            "project" => "Shop",
            "repository" => "fixtures"
          }
        ])

      view
      |> form("#project-form",
        project: %{
          name: "fixture-alpha",
          repo_url: fixture.bare_path,
          default_branch: fixture.default_branch,
          effort_fallback_policy: "block_and_ask",
          pr_automation_reaches_prod: "unknown",
          safe_publish_branch_prefix: "beam/",
          allowed_companion_repos_json: ~s(["https://github.com/acme/dns.git"]),
          named_checks_json: named_checks,
          sandbox_profile_json: ~s({"profile":"ex_sandbox_bwrap_offline","timeout_sec":120}),
          risk_rules_json: ~s({"critical_paths":["infra/*alb*"]}),
          production_branch_patterns_json: ~s(["main","prod/*"]),
          permitted_connectors_json: connectors
        }
      )
      |> render_submit()

      created = Projects.get_project_by_name("fixture-alpha")
      assert %Project{policy_version: 1} = created

      rendered = render(view)
      assert rendered =~ "fixture-alpha"
      assert rendered =~ "policy v1"
      assert rendered =~ "unit_fast"
      assert rendered =~ "azure_devops"

      # Edit policy -> bumps policy_version to 2
      view
      |> element("button[phx-click='edit_project'][phx-value-id='#{created.id}']")
      |> render_click()

      view
      |> form("#project-form",
        project: %{
          pr_automation_reaches_prod: "no",
          effort_fallback_policy: "downgrade_to_haiku_standard"
        }
      )
      |> render_submit()

      updated = Projects.get_project!(created.id)
      assert updated.policy_version == 2
      assert render(view) =~ "policy v2"

      # Delete unused project succeeds
      view
      |> element("button[phx-click='delete_project'][phx-value-id='#{created.id}']")
      |> render_click()

      assert Projects.get_project(created.id) == nil

      # Verify BlockedLocal renders exact fail-closed banner with zero host-fallback toggle
      Application.put_env(:beam, :sandbox_runner, Beam.Sandbox.Runners.BlockedLocal)
      assert Beam.Sandbox.Runner.adapter() == Beam.Sandbox.Runners.BlockedLocal
      {:ok, blocked_view, blocked_html} = live(conn, ~p"/setup")
      assert blocked_html =~ "Blocked — Fail-Closed (No Linux Worker)"
      refute blocked_html =~ "allow_host_fallback"

      assert render_click(blocked_view, "rerun_preflight") =~
               "Blocked — Fail-Closed (No Linux Worker)"
    end
  end

  # ---------------------------------------------------------------------------
  # 2. End-to-End M2 Test: SetupLive -> NewRunLive -> Worker -> RunLive
  # ---------------------------------------------------------------------------

  describe "M2 end-to-end web run" do
    test "registers GitFixture in SetupLive, launches in NewRunLive, and displays cited finding in RunLive",
         %{conn: conn} do
      fixture = GitFixture.create_repo()
      on_exit(fn -> GitFixture.cleanup(fixture) end)

      # Step 1: Register GitFixture in SetupLive
      {:ok, setup_view, _} = live(conn, ~p"/setup")

      connectors =
        Jason.encode!([
          %{
            "connector" => "azure_devops",
            "organization" => "Demo",
            "project" => "Shop",
            "repository" => "fixtures"
          }
        ])

      setup_view
      |> form("#project-form",
        project: %{
          name: "sample-checkout",
          repo_url: fixture.bare_path,
          default_branch: fixture.default_branch,
          permitted_connectors_json: connectors
        }
      )
      |> render_submit()

      project = Projects.get_project_by_name("sample-checkout")
      assert project != nil

      # Step 2: Open NewRunLive, verify suggestion + deterministic preview + connectors unchecked by default
      {:ok, new_view, new_html} = live(conn, ~p"/runs/new")
      assert new_html =~ "local_owner"

      changed_html =
        new_view
        |> form("#new-run-form",
          run: %{
            goal: "Investigate greeting implementation in sample-checkout repo"
          }
        )
        |> render_change()

      assert changed_html =~ "Suggested project:"
      assert changed_html =~ "sample-checkout"

      confirmed_html = new_view |> element("#confirm-suggested-project-btn") |> render_click()
      # Pre-launch preview pins exact short + full SHA from GitFixture
      assert confirmed_html =~ String.slice(fixture.base_sha, 0, 7)
      assert confirmed_html =~ fixture.base_sha
      assert confirmed_html =~ "Goal / Bug Fix"
      assert confirmed_html =~ "ExSandbox · Bubblewrap on Linux · Offline"
      # Scoped read-only connector checkbox exists and is unchecked by default
      assert confirmed_html =~ "connector-opt-0"
      refute confirmed_html =~ ~r/id="connector-opt-0"[^>]*checked/

      # Step 3: Submit NewRunLive -> live redirect to /runs/:id
      assert {:error, {:live_redirect, %{to: "/runs/" <> run_id}}} =
               new_view
               |> form("#new-run-form",
                 run: %{
                   goal: "Investigate greeting implementation in sample-checkout repo",
                   project_id: project.id,
                   mode: "goal"
                 }
               )
               |> render_submit()

      run = Runs.get_run!(run_id)
      assert run.base_commit_sha == fixture.base_sha
      # Stop auto-started RunServer so our scripted FakePeer WorkerServer claims deterministically
      RunSupervisor.stop_run(run.id)

      # Step 4: Plan + run read-only Haiku investigation with FakePeer producing lib/sample.ex:2 citation
      {:ok, _rev} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{
              "id" => "find_greeting",
              "kind" => "investigate",
              "objective" => "Locate Sample.greeting/0 and cite file:line",
              "deliverable" => "Cited finding"
            }
          ]
        })

      {:ok, claimed} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: true)

      scenario = %{
        responses: [
          %{
            "result_status" => "confirmed",
            "deliverable_summary" => "Sample.greeting/0 returns :ok at lib/sample.ex:2",
            "citations" => [
              %{
                "source_ref" => "lib/sample.ex:2",
                "scope" => "Sample module greeting function"
              }
            ]
          }
        ]
      }

      {:ok, worker_pid} =
        WorkerServer.start_link(claimed.attempt.id,
          notify_pid: self(),
          acp_opts: [adapter: FakePeer, scenario: scenario, use_default_supervisor: false]
        )

      ref = Process.monitor(worker_pid)
      assert_receive {:worker_finished, _, {:ok, _}}, 5_000
      assert_receive {:DOWN, ^ref, :process, ^worker_pid, :normal}, 2_000

      # Step 5: RunLive displays cited file:line finding and accepted_confirmed status
      {:ok, _run_view, run_html} = live(conn, ~p"/runs/#{run.id}")
      assert run_html =~ "find_greeting"
      assert run_html =~ "lib/sample.ex:2"
      assert run_html =~ "accepted_confirmed"
      assert run_html =~ String.slice(fixture.base_sha, 0, 7)
    end
  end

  # ---------------------------------------------------------------------------
  # 3. M2 Close/Reopen & Refresh, Dedup, Concurrent Active Run & HomeRedirect
  # ---------------------------------------------------------------------------

  describe "M2 close/reopen, dedup, and active run" do
    test "handles mid-attempt LiveView stop, double-submit dedup, concurrent run conflict, and HomeRedirect",
         %{conn: conn, operator: operator} do
      fixture = GitFixture.create_repo()
      on_exit(fn -> GitFixture.cleanup(fixture) end)

      {:ok, project} =
        Projects.create_project(
          %{
            name: "resilient-proj",
            repo_url: fixture.bare_path,
            default_branch: fixture.default_branch
          },
          operator
        )

      # Double-submit same creation_request_id across two submissions -> exactly 1 run
      shared_req_id = Validations.uuid7()

      {:ok, view_a, _} = live(conn, ~p"/runs/new")

      assert {:error, {:live_redirect, %{to: "/runs/" <> run_id_1}}} =
               render_submit(view_a, "launch_run", %{
                 "run" => %{
                   "project_id" => project.id,
                   "mode" => "goal",
                   "goal" => "Check resilience across browser close",
                   "creation_request_id" => shared_req_id
                 }
               })

      {:ok, view_b, _} = live(conn, ~p"/runs/new")

      assert {:error, {:live_redirect, %{to: "/runs/" <> run_id_2}}} =
               render_submit(view_b, "launch_run", %{
                 "run" => %{
                   "project_id" => project.id,
                   "mode" => "goal",
                   "goal" => "Check resilience across browser close",
                   "creation_request_id" => shared_req_id
                 }
               })

      assert run_id_1 == run_id_2
      assert Repo.aggregate(Run, :count) == 1

      # HomeRedirect routes GET / -> /runs/:id while run is active
      home_resp = get(conn, ~p"/")
      assert redirected_to(home_resp) == "/runs/#{run_id_1}"

      # Distinct concurrent second run is rejected and surfaces direct link to active run
      {:ok, view_c, _} = live(conn, ~p"/runs/new")

      conflict_html =
        render_submit(view_c, "launch_run", %{
          "run" => %{
            "project_id" => project.id,
            "mode" => "goal",
            "goal" => "Distinct second concurrent run",
            "creation_request_id" => Validations.uuid7()
          }
        })

      assert conflict_html =~ "Active run already in progress"
      assert conflict_html =~ "/runs/#{run_id_1}"
      assert Repo.aggregate(Run, :count) == 1

      # Stop auto-started RunServer so our scripted FakePeer WorkerServer claims deterministically
      RunSupervisor.stop_run(run_id_1)

      # Start an investigation task, open RunLive, kill LiveView mid-attempt, let worker finish, remount
      {:ok, _rev} =
        RevisionEngine.apply_proposal(run_id_1, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{
              "id" => "survive_close",
              "kind" => "investigate",
              "objective" => "Survive browser close mid-attempt",
              "deliverable" => "Cited finding"
            }
          ]
        })

      {:ok, claimed} = Scheduler.claim_next_task(run_id_1, admission_limit: 2, broadcast: true)

      {:ok, run_view, initial_html} = live(conn, ~p"/runs/#{run_id_1}")
      assert initial_html =~ "survive_close"

      # Kill LiveView mid-attempt (simulating closing the browser tab)
      lv_pid = run_view.pid
      assert :ok = GenServer.stop(lv_pid, :normal)
      refute Process.alive?(lv_pid)

      # Worker completes while LiveView is closed
      scenario = %{
        responses: [
          %{
            "result_status" => "confirmed",
            "deliverable_summary" =>
              "Completed cleanly while browser was closed (lib/sample.ex:1)",
            "citations" => [
              %{"source_ref" => "lib/sample.ex:1", "scope" => "Module definition"}
            ]
          }
        ]
      }

      {:ok, worker_pid} =
        WorkerServer.start_link(claimed.attempt.id,
          notify_pid: self(),
          acp_opts: [adapter: FakePeer, scenario: scenario, use_default_supervisor: false]
        )

      ref = Process.monitor(worker_pid)
      assert_receive {:worker_finished, _, {:ok, _}}, 5_000
      assert_receive {:DOWN, ^ref, :process, ^worker_pid, :normal}, 2_000

      # Remount RunLive and assert exact state + COUNT(task_attempts) == 1
      {:ok, _reopened_view, reopened_html} = live(conn, ~p"/runs/#{run_id_1}")
      assert reopened_html =~ "lib/sample.ex:1"
      assert reopened_html =~ "accepted_confirmed"

      attempt_count =
        TaskAttempt
        |> where([a], a.run_id == ^run_id_1)
        |> Repo.aggregate(:count)

      assert attempt_count == 1

      # Cancelling run releases active_run_slot so GET / returns to /runs/new
      {:ok, _} = Runs.cancel_run(run_id_1, operator)
      assert redirected_to(get(conn, ~p"/")) == "/runs/new"
    end
  end

  # ---------------------------------------------------------------------------
  # 4. Reconnect & Missed-Event Catch-Up Test
  # ---------------------------------------------------------------------------

  describe "RunLive reconnect catch-up" do
    test "catches up 5 disconnected events and live gaps with zero dropped or duplicated events",
         %{conn: conn, operator: operator} do
      project = create_project!(operator)
      run = create_run!(operator, project)

      {:ok, view1, html1} = live(conn, ~p"/runs/#{run.id}")
      base_seq = run.last_event_seq
      assert html1 =~ ~s(data-last-applied-seq="#{base_seq}")

      # Disconnect LiveView
      assert :ok = GenServer.stop(view1.pid, :normal)
      refute Process.alive?(view1.pid)

      # Append 5 run_events while LiveView is disconnected
      disconnected_events =
        for i <- 1..5 do
          Events.append_event!(run.id, %{
            event_type: "disconnect_catchup_step_#{i}",
            entity_type: "run",
            entity_id: run.id,
            actor: "system",
            payload: %{step: i}
          })
        end

      expected_seq_after_remount = List.last(disconnected_events).seq
      assert expected_seq_after_remount == base_seq + 5

      # Remount RunLive -> all 5 missed events present, exact last_applied_seq, 0 duplicates
      {:ok, view2, html2} = live(conn, ~p"/runs/#{run.id}")
      assert html2 =~ ~s(data-last-applied-seq="#{expected_seq_after_remount}")

      for ev <- disconnected_events do
        assert html2 =~ ev.event_type
        assert count_occurrences(html2, ~s(id="run-event-seq-#{ev.seq}")) == 1
      end

      # Now test live mid-connection gap catch-up via list_events_since/3:
      # Append 5 more events without broadcasting the first 4, then broadcast ONLY the 5th!
      gap_events =
        for i <- 1..5 do
          Events.append_event!(run.id, %{
            event_type: "live_gap_step_#{i}",
            entity_type: "run",
            entity_id: run.id,
            actor: "system",
            payload: %{step: i}
          })
        end

      last_gap_event = List.last(gap_events)
      Events.broadcast_after_commit(last_gap_event)

      html3 = render(view2)
      assert html3 =~ ~s(data-last-applied-seq="#{last_gap_event.seq}")

      for ev <- gap_events do
        assert html3 =~ ev.event_type
        assert count_occurrences(html3, ~s(id="run-event-seq-#{ev.seq}")) == 1
      end

      # Duplicate / out-of-order broadcast of already-applied seq is dropped with 0 duplicates
      Events.broadcast_after_commit(hd(gap_events))
      Events.broadcast_after_commit(last_gap_event)
      html4 = render(view2)

      for ev <- gap_events do
        assert count_occurrences(html4, ~s(id="run-event-seq-#{ev.seq}")) == 1
      end
    end
  end

  # ---------------------------------------------------------------------------
  # 5. M3 / M4 / M5 UI Views, Inspector, Alerts & Server-Authorized Controls
  # ---------------------------------------------------------------------------

  describe "RunLive M3/M4/M5 views and controls" do
    test "renders pinned banner on list/graph, task inspector, telemetry alerts, and authorized controls",
         %{conn: conn, operator: operator, state_dir: state_dir, data_dir: data_dir} do
      project =
        create_project!(operator, %{
          named_checks_json:
            Jason.encode!([
              %{
                "name" => "checkout_regression",
                "command" => "mix test",
                "runner_profile" => "ex_sandbox_bwrap_offline",
                "preapproved_offline" => true
              }
            ]),
          permitted_connectors_json:
            Jason.encode!([
              %{
                "connector" => "azure_devops",
                "enabled" => true,
                "scope" => "read_only",
                "organization" => "Demo",
                "project" => "Shop",
                "repository" => "fixtures",
                "allowed_paths" => ["/checkout/"]
              }
            ]),
          risk_rules_json: ~s({"critical_paths":["infra/*alb*"]})
        })

      run =
        create_run!(operator, project, %{
          goal: "Remove unused ALB listener and verify DNS production routing",
          credit_limit_micros: 1_000_000,
          credit_stop_threshold_bps: 9_000
        })

      # Create DAG with multiple dependency states + independent continuing task
      {:ok, rev} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "requested_workers" => 3,
          "tasks" => [
            %{
              "id" => "t_confirmed",
              "kind" => "investigate",
              "objective" => "Inspect ALB listener configuration",
              "deliverable" => "Confirmed config finding"
            },
            %{
              "id" => "t_unknown",
              "kind" => "investigate",
              "objective" => "Check live DNS traffic export",
              "deliverable" => "Traffic confirmation"
            },
            %{
              "id" => "t_approval",
              "kind" => "verify",
              "check_name" => "checkout_regression",
              "objective" => "Verify checkout fixture against pinned revision",
              "deliverable" => "Verification report"
            },
            %{
              "id" => "t_downstream",
              "kind" => "investigate",
              "objective" => "Summarize final ALB removal safety",
              "deliverable" => "Safety verdict",
              "depends_on" => [
                %{"task_id" => "t_confirmed", "satisfaction_mode" => "completed_confirmed"},
                %{"task_id" => "t_unknown", "satisfaction_mode" => "completed_confirmed"},
                %{"task_id" => "t_approval", "satisfaction_mode" => "verified_candidate"}
              ]
            },
            %{
              "id" => "t_continuing",
              "kind" => "investigate",
              "objective" => "Audit remaining ingress target groups",
              "deliverable" => "Ingress audit"
            }
          ]
        })

      tasks_by_key = Map.new(rev.tasks, &{&1.logical_key, &1})
      t_conf = tasks_by_key["t_confirmed"]
      t_unk = tasks_by_key["t_unknown"]
      t_app = tasks_by_key["t_approval"]
      t_cont = tasks_by_key["t_continuing"]

      # Mark t_confirmed completed + accepted_confirmed, with a prior superseded attempt + valid citation + redacted artifact
      now = Validations.utc_now_usec()
      now_iso = Validations.iso8601_usec(now)

      {:ok, att_superseded} =
        %TaskAttempt{}
        |> TaskAttempt.changeset(%{
          run_id: run.id,
          task_id: t_conf.id,
          attempt_number: 1,
          plan_revision: 1,
          worker_node: "test:node",
          model_id: "haiku_5_5",
          requested_effort: "default",
          verified_effort: "default",
          base_commit_sha: @base_sha,
          process_status: "cancelled",
          outcome_status: "superseded",
          reconciliation_status: "none",
          superseded_at: now
        })
        |> Repo.insert()

      assert att_superseded.outcome_status == "superseded"

      {:ok, att_valid} =
        %TaskAttempt{}
        |> TaskAttempt.changeset(%{
          run_id: run.id,
          task_id: t_conf.id,
          attempt_number: 2,
          plan_revision: 1,
          worker_node: "test:node",
          model_id: "haiku_5_5",
          requested_effort: "default",
          verified_effort: "default",
          base_commit_sha: @base_sha,
          process_status: "exited_ok",
          outcome_status: "completed_valid",
          reconciliation_status: "none",
          new_evidence_count: 1,
          finished_at: now
        })
        |> Repo.insert()

      Repo.query!(
        "UPDATE tasks SET status = 'completed', finding_status = 'accepted_confirmed', attempt_count = 2, updated_at = ?1 WHERE id = ?2",
        [now_iso, t_conf.id]
      )

      %EvidenceItem{}
      |> EvidenceItem.changeset(%{
        run_id: run.id,
        task_id: t_conf.id,
        attempt_id: att_valid.id,
        evidence_kind: "investigation_finding",
        certainty: "confirmed",
        summary_redacted: "ALB listener rule removed in infra/alb.tf:42",
        source_ref: "infra/alb.tf:42",
        observed_at: now,
        scope_description: "Terraform ALB module listener rules",
        uncertainty_notes: "Live DNS cutover still requires fresh export",
        commit_sha: @head_sha,
        inputs_digest: String.duplicate("1", 64),
        environment_digest: @env_digest,
        policy_version: 1,
        composite_binding_digest: String.duplicate("2", 64),
        applicability_status: "valid"
      })
      |> Repo.insert!()

      # Write a bounded redacted artifact file for t_conf
      art_path = Path.join(data_dir, "worker_summary.txt")
      File.write!(art_path, "Redacted summary line 1: infra/alb.tf listener removed cleanly.")

      %ArtifactRecord{}
      |> ArtifactRecord.changeset(%{
        run_id: run.id,
        task_id: t_conf.id,
        attempt_id: att_valid.id,
        artifact_kind: "worker_summary",
        storage_path: art_path,
        content_type: "text/plain",
        sha256_digest:
          Validations.sha256_hex(
            "Redacted summary line 1: infra/alb.tf listener removed cleanly."
          ),
        byte_size: 62,
        max_bytes_limit: 4_096,
        was_truncated: false,
        redaction_status: "redacted",
        redaction_rules_version: 1,
        retention_expires_at: DateTime.add(now, 86_400, :second)
      })
      |> Repo.insert!()

      # Mark t_unknown completed with accepted_unknown + unknown evidence (causes blocked: unknown!)
      {:ok, att_unk} =
        %TaskAttempt{}
        |> TaskAttempt.changeset(%{
          run_id: run.id,
          task_id: t_unk.id,
          attempt_number: 1,
          plan_revision: 1,
          worker_node: "test:node",
          model_id: "haiku_5_5",
          requested_effort: "default",
          base_commit_sha: @base_sha,
          process_status: "exited_ok",
          outcome_status: "completed_unknown",
          reconciliation_status: "none",
          finished_at: now
        })
        |> Repo.insert()

      Repo.query!(
        "UPDATE tasks SET status = 'completed', finding_status = 'accepted_unknown', attempt_count = 1, updated_at = ?1 WHERE id = ?2",
        [now_iso, t_unk.id]
      )

      %EvidenceItem{}
      |> EvidenceItem.changeset(%{
        run_id: run.id,
        task_id: t_unk.id,
        attempt_id: att_unk.id,
        evidence_kind: "investigation_finding",
        certainty: "unknown",
        summary_redacted: "DNS export is three days old and still references the ALB.",
        source_ref: "snapshot:dns-export-old",
        observed_at: now,
        scope_description: "DNS records referencing ALB",
        uncertainty_notes:
          "Attach a newer snapshot or authorize a read-only check of the DNS repository.",
        commit_sha: @head_sha,
        inputs_digest: String.duplicate("3", 64),
        environment_digest: @env_digest,
        policy_version: 1,
        composite_binding_digest: String.duplicate("4", 64),
        applicability_status: "valid"
      })
      |> Repo.insert!()

      # Create a pending test_access_fetch decision on t_approval (causes blocked: approval!)
      {:ok, decision} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: t_app.id,
          decision_kind: "test_access_fetch",
          check_name: "checkout_regression",
          operation: "read_file",
          resource: %{
            connector: "azure_devops",
            organization: "Demo",
            project: "Shop",
            repository: "fixtures",
            commit_sha: String.duplicate("c", 40),
            path: "/checkout/order.json"
          },
          agent_rationale: "Verify regression with pinned fixture"
        })

      assert decision.status == "pending"

      # Mark t_continuing as running so it appears under Independent Checks Continuing While Waiting
      Repo.query!(
        "UPDATE tasks SET status = 'running', updated_at = ?1 WHERE id = ?2",
        [now_iso, t_cont.id]
      )

      # Inject effort_mismatch_json, metering_delayed, credits_reported_total_micros, and credit ledger entry
      mismatch_json =
        Jason.encode!(%{
          "requested_planner" => "haiku_max",
          "requested_effort" => "max",
          "active_effort" => "default",
          "message" => "Haiku Max effort unavailable; paused with zero silent Opus spend."
        })

      Repo.query!(
        """
        UPDATE runs
        SET effort_mismatch_json = ?1,
            metering_delayed = 1,
            credits_reported_total_micros = 250000,
            credits_estimated_outstanding_micros = 700000,
            updated_at = ?2
        WHERE id = ?3
        """,
        [mismatch_json, now_iso, run.id]
      )

      %CreditLedgerEntry{}
      |> CreditLedgerEntry.changeset(%{
        run_id: run.id,
        model_id: "haiku_5_5",
        effort_level: "default",
        entry_kind: "reported_usage",
        credits_micros: 250_000,
        metering_state: "reported_final",
        recorded_at: now
      })
      |> Repo.insert!()

      # 1. Verify ?view=list renders dedicated Dependencies column, pinned banner above list, and telemetry alerts
      {:ok, view, list_html} = live(conn, ~p"/runs/#{run.id}?view=list")
      assert list_html =~ "Dependencies"
      assert list_html =~ "met"
      assert list_html =~ "blocked: unknown"
      assert list_html =~ "blocked: approval"
      assert list_html =~ "pinned-blocker-banner"
      assert list_html =~ "Independent Checks Continuing While Waiting"
      assert list_html =~ "t_continuing"
      assert list_html =~ "effort-mismatch-alert"
      assert list_html =~ "Zero silent Opus spend"
      assert list_html =~ "delayed-metering-warning"
      assert list_html =~ "Delayed-Metering Uncertainty"
      assert list_html =~ "0.2500 cr"

      # Assert pinned blocker banner appears BEFORE the task list in DOM order
      {banner_pos, _} = :binary.match(list_html, "id=\"pinned-blocker-banner\"")
      {list_pos, _} = :binary.match(list_html, "id=\"run-task-list\"")
      assert banner_pos < list_pos

      # 2. Switch to ?view=graph -> pinned banner STILL above graph, DAG nodes render
      graph_html = view |> element("#view-toggle-graph") |> render_click()
      assert graph_html =~ ~s(id="run-dag-graph")
      assert has_element?(view, "#graph-viewport[phx-hook=WorkflowCanvas] button[data-zoom=fit]")
      assert graph_html =~ "id=\"pinned-blocker-banner\""
      {banner_pos_g, _} = :binary.match(graph_html, "id=\"pinned-blocker-banner\"")
      {graph_pos, _} = :binary.match(graph_html, "id=\"run-dag-graph\"")
      assert banner_pos_g < graph_pos

      # 3. Click task node in graph -> opens ?task=:id inspector drawer with citations, superseded tag, readonly badge, artifact
      inspector_html = view |> element("#dag-node-#{t_conf.id}") |> render_click()
      assert inspector_html =~ "id=\"task-inspector-drawer\""
      assert inspector_html =~ "read-only · 0 writable paths"
      assert inspector_html =~ "superseded"
      assert inspector_html =~ "infra/alb.tf:42"
      assert inspector_html =~ "Terraform ALB module listener rules"
      assert inspector_html =~ "Live DNS cutover still requires fresh export"
      assert inspector_html =~ "Redacted summary line 1: infra/alb.tf listener removed cleanly."

      # 4. Server-authorized controls: queue_correction, pause, resume, attach_snapshot, increase_opus_budget, human_critical_review, cancel
      view
      |> form("#queue-correction-form", correction: %{note: "Focus on remaining ingress routes"})
      |> render_submit()

      events_after_corr = Runs.list_events_since(run.id, 0, 200)
      assert Enum.any?(events_after_corr, &(&1.event_type == "correction_queued"))

      view |> element("#pause-run-btn") |> render_click()
      assert Runs.get_run!(run.id).status == "paused"

      view |> element("#resume-run-btn") |> render_click()
      assert Runs.get_run!(run.id).status == "running"

      view |> element("#toggle-snapshot-btn") |> render_click()

      view
      |> form("#attach-snapshot-form",
        snapshot: %{
          name: "dns-fresh.json",
          source_ref: "snapshot://local/dns-fresh",
          notes: "Fresh sanitized DNS export"
        }
      )
      |> render_submit()

      assert Runs.get_run!(run.id).data_sources_json =~ "dns-fresh.json"

      prev_allowance = Runs.get_run!(run.id).opus_turn_allowance
      view |> element("#increase-opus-budget-btn") |> render_click()
      assert Runs.get_run!(run.id).opus_turn_allowance == prev_allowance + 1

      # Critical run: 1-click blind sign-off removed from RunLive; routes to Review & Deliver publish gates
      assert Runs.get_run!(run.id).risk_category == "critical"
      refute has_element?(view, "#record-human-review-btn")

      assert has_element?(
               view,
               "#review-critical-signoff-link[href='/runs/#{run.id}/review#publish-gates-section']"
             )

      # Direct blind event without candidate commit confirmation is safely refused
      refused_html = render_click(view, "record_human_critical_review", %{})
      assert refused_html =~ "Review &amp; Deliver"
      assert Runs.get_run!(run.id).human_critical_review_candidate_sha == nil

      # Destructive & budget controls carry explicit confirmation prompts and disable-with labels
      assert has_element?(view, "#increase-opus-budget-btn[data-confirm][phx-disable-with]")
      assert has_element?(view, "#cancel-run-btn[data-confirm][phx-disable-with]")

      # Cancel run cleanly
      view |> element("#cancel-run-btn") |> render_click()
      assert Runs.get_run!(run.id).status == "cancelled"

      # Finished/cancelled run keeps top-nav Review and Current Run links clickable (never wiped by RunLive)
      assert has_element?(
               view,
               "nav[aria-label='Primary navigation'] a[href='/runs/#{run.id}/review']"
             )

      assert has_element?(
               view,
               "nav[aria-label='Primary navigation'] a[href='/runs/#{run.id}']"
             )

      # Server-side authz check: rotating operator token rejects mutating event on an open LiveView cleanly!
      run2 = create_run!(operator, project)
      {:ok, view_auth, _} = live(conn, ~p"/runs/#{run2.id}")
      {:ok, _} = LocalSession.rotate_token(state_dir)

      assert {:error, {:redirect, %{to: "/unlock", flash: flash_token}}} =
               result = view_auth |> element("#pause-run-btn") |> render_click()

      assert is_binary(flash_token)
      {:ok, unlock_conn} = follow_redirect(result, conn, "/unlock")
      assert html_response(unlock_conn, 200) =~ "no longer authorized"
      assert Runs.get_run!(run2.id).status == "running"
    end
  end

  # ---------------------------------------------------------------------------
  # 6. UI/UX Polish Regressions: SetupLive, NewRunLive & RunLive
  # ---------------------------------------------------------------------------

  describe "UI/UX polish regressions" do
    test "SetupLive collapses preflight, inserts templates, highlights edit row, and confirms delete",
         %{conn: conn, operator: operator} do
      # With 0 projects, Preflight details starts collapsed behind compact status bar
      {:ok, view, empty_html} = live(conn, ~p"/setup")
      assert empty_html =~ ~s(id="preflight-diagnostics-details")
      refute empty_html =~ ~r/<details[^>]*id="preflight-diagnostics-details"[^>]*open/
      assert empty_html =~ "FakePeer (Test Stub)"
      refute empty_html =~ "Elixir.Beam"
      refute empty_html =~ ~r/>\s*fake_peer\s*</
      assert empty_html =~ ~s(phx-debounce="400")
      assert empty_html =~ ~s(phx-hook="CopyToClipboard")
      assert empty_html =~ ~s(id="preflight-env-digest-sha-copy")
      refute empty_html =~ "`"

      # Typing invalid JSON marks field aria-invalid and links aria-describedby to error
      invalid_html =
        view
        |> form("#project-form",
          project: %{
            name: "template-proj",
            repo_url: "https://github.com/acme/template.git",
            named_checks_json: "{not-json"
          }
        )
        |> render_change()

      assert invalid_html =~ ~s(id="project_named_checks_json")
      assert invalid_html =~ ~s(aria-invalid="true")
      assert invalid_html =~ ~s(id="project_named_checks_json-error")

      # Clicking "Insert template" populates valid JSON while preserving typed project name
      templated_html =
        view
        |> element("#insert-template-named_checks_json")
        |> render_click()

      assert templated_html =~ "unit_tests"
      assert templated_html =~ "ex_sandbox_bwrap_offline"
      assert templated_html =~ "template-proj"

      # Register a project with an active run + pending approval to verify edit highlight & invalidation warning
      project = create_project!(operator, %{name: "polish-setup-proj"})
      run = create_run!(operator, project)

      {:ok, _decision} =
        Approvals.create_request(%{
          run_id: run.id,
          decision_kind: "budget_increase",
          agent_rationale: "Need extra turn"
        })

      {:ok, view2, populated_html} = live(conn, ~p"/setup")
      # Projects prioritizes repositories; Settings opens the full diagnostics.
      refute has_element?(view2, "#preflight-diagnostics-details[open]")
      assert has_element?(view2, "#preflight-status-bar", "Sandbox")
      {:ok, settings, _} = live(conn, ~p"/settings")
      assert has_element?(settings, "#preflight-diagnostics-details[open]")
      refute has_element?(settings, "#project-form")
      assert populated_html =~ ~s(phx-hook="ScrollIntoView")
      # Delete button requires browser confirmation
      assert has_element?(
               view2,
               "button[phx-click='delete_project'][phx-value-id='#{project.id}'][data-confirm]"
             )

      # Clicking Edit highlights the active project row, triggers ScrollIntoView, and shows pending approval invalidation count
      edit_html =
        view2
        |> element("button[phx-click='edit_project'][phx-value-id='#{project.id}']")
        |> render_click()

      assert has_element?(view2, "#project-row-#{project.id}[aria-current='true']")
      assert edit_html =~ ~r/data-scroll-trigger="edit-#{project.id}-/
      assert edit_html =~ ~s(id="policy-invalidation-notice")
      assert edit_html =~ "invalidate"
      assert edit_html =~ "pending approval"
    end

    test "NewRunLive extracts PR URL, locks manual mode, warns unresolved pr_ref, converts credits, and disables active submit",
         %{conn: conn, operator: operator} do
      fixture = GitFixture.create_repo()
      on_exit(fn -> GitFixture.cleanup(fixture) end)

      project =
        create_project!(operator, %{
          name: "pr-polish-proj",
          repo_url: fixture.bare_path,
          default_branch: fixture.default_branch
        })

      {:ok, view, initial_html} = live(conn, ~p"/runs/new?project_id=#{project.id}")
      # Ready badge (never misleading status="running" before launch) and explicit labels
      assert initial_html =~ ~s(data-status-value="ready")
      refute initial_html =~ ~s(data-status-value="running")
      assert initial_html =~ ~s(for="run_base_ref")
      assert initial_html =~ ~s(id="run_credit_limit")
      assert initial_html =~ ~s(id="run_credit_stop_threshold_pct")
      assert initial_html =~ ~s(phx-debounce="300")
      assert initial_html =~ ~s(phx-hook="CopyToClipboard")
      assert initial_html =~ ~s(id="preview-base-sha-copy")
      refute initial_html =~ "`"

      # Pasting PR URL into Goal extracts pr_url, auto-switches to pr_review with notice, and warns instead of duplicating base_sha
      pr_url = "https://github.com/acme/pr-polish-proj/pull/248"

      pr_html =
        view
        |> form("#new-run-form",
          run: %{
            goal: "Please review #{pr_url}"
          }
        )
        |> render_change()

      assert pr_html =~ ~s(id="mode-auto-switch-notice")
      assert has_element?(view, "#run_pr_url[value='#{pr_url}']")
      assert pr_html =~ ~s(id="preview-pr-head-warning")
      assert pr_html =~ "PR head ref pending"
      refute has_element?(view, "#preview-head-sha")

      # Providing an unresolved local pr_ref warns clearly without silently duplicating base_sha
      unresolved_html =
        view
        |> form("#new-run-form",
          run: %{
            pr_ref: "refs/heads/does-not-exist-locally"
          }
        )
        |> render_change()

      assert unresolved_html =~ ~s(id="preview-pr-head-warning")
      assert unresolved_html =~ "PR head ref unresolved locally"
      assert unresolved_html =~ "does-not-exist-locally"
      refute has_element?(view, "#preview-head-sha")
      refute unresolved_html =~ "`"

      # Switching manually back to "goal" locks mode so subsequent goal keystrokes NEVER hijack back to pr_review
      switched_back_html =
        view
        |> form("#new-run-form",
          run: %{
            mode: "goal",
            pr_ref: ""
          }
        )
        |> render_change()

      refute switched_back_html =~ ~s(id="mode-auto-switch-notice")
      assert has_element?(view, "#run_mode option[value='goal'][selected]")

      after_more_typing_html =
        view
        |> form("#new-run-form",
          run: %{
            goal: "Please review #{pr_url} and add regression tests",
            credit_limit: "2.5",
            credit_stop_threshold_pct: "85"
          }
        )
        |> render_change()

      assert has_element?(view, "#run_mode option[value='goal'][selected]")
      assert after_more_typing_html =~ "2.5000 cr"
      assert after_more_typing_html =~ "85%"

      # Submitting persists extracted pr_url (never nil) and converts human credits/pct accurately
      assert {:error, {:live_redirect, %{to: "/runs/" <> launched_run_id}}} =
               view
               |> form("#new-run-form",
                 run: %{
                   goal: "Please review #{pr_url} and add regression tests",
                   credit_limit: "2.5",
                   credit_stop_threshold_pct: "85"
                 }
               )
               |> render_submit()

      launched = Runs.get_run!(launched_run_id)
      RunSupervisor.stop_run(launched.id)

      assert launched.mode == "goal"
      assert launched.pr_url == pr_url
      assert launched.credit_limit_micros == 2_500_000
      assert launched.credit_stop_threshold_bps == 8_500

      # While an active run exists, #start-run-submit is disabled and active-run link stays prominent
      {:ok, blocked_new_view, blocked_new_html} = live(conn, ~p"/runs/new")
      assert blocked_new_html =~ ~s(id="active-run-conflict-banner")
      assert blocked_new_html =~ ~s(id="active-run-direct-link")
      assert has_element?(blocked_new_view, "#start-run-submit[disabled]")
    end

    test "RunLive preserves live forms, uses nav switcher, keeps graph view, mounts hooks, and deduplicates alerts",
         %{conn: conn, operator: operator} do
      project = create_project!(operator, %{name: "runlive-polish-proj"})

      run =
        create_run!(operator, project, %{
          goal: "Audit PR metadata, drawer focus, and live form preservation",
          pr_url: "https://github.com/acme/runlive-polish-proj/pull/99",
          pr_ref: "feature/polish-99",
          time_limit_sec: 1_800
        })

      {:ok, rev} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{
              "id" => "t_running_check",
              "kind" => "investigate",
              "objective" => "Independent running check",
              "deliverable" => "Check finding"
            },
            %{
              "id" => "t_unknown_overflow",
              "kind" => "investigate",
              "objective" => "Produce multiple unknown evidence findings",
              "deliverable" => "Findings"
            }
          ]
        })

      tasks_by_key = Map.new(rev.tasks, &{&1.logical_key, &1})
      t_running = tasks_by_key["t_running_check"]
      t_unknown = tasks_by_key["t_unknown_overflow"]

      now = Validations.utc_now_usec()
      now_iso = Validations.iso8601_usec(now)

      Repo.query!(
        "UPDATE tasks SET status = 'running', updated_at = ?1 WHERE id = ?2",
        [now_iso, t_running.id]
      )

      # Insert effort_mismatch_json + matching pending effort_mismatch_fallback decision -> must deduplicate blocker
      mismatch_json =
        Jason.encode!(%{
          "requested_effort" => "max",
          "active_effort" => "default",
          "message" => "Effort max unavailable on ACP."
        })

      Repo.query!(
        "UPDATE runs SET effort_mismatch_json = ?1, updated_at = ?2 WHERE id = ?3",
        [mismatch_json, now_iso, run.id]
      )

      {:ok, _effort_dec} =
        Approvals.create_request(%{
          run_id: run.id,
          decision_kind: "effort_mismatch_fallback",
          agent_rationale: "ACP fallback required"
        })

      # Insert 4 valid unknown evidence items -> must show "+1 more unconfirmed evidence item"
      {:ok, att} =
        %TaskAttempt{}
        |> TaskAttempt.changeset(%{
          run_id: run.id,
          task_id: t_unknown.id,
          attempt_number: 1,
          plan_revision: 1,
          worker_node: "test:node",
          model_id: "haiku_5_5",
          requested_effort: "default",
          base_commit_sha: @base_sha,
          process_status: "exited_ok",
          outcome_status: "completed_unknown",
          reconciliation_status: "none",
          finished_at: now
        })
        |> Repo.insert()

      for idx <- 1..4 do
        %EvidenceItem{}
        |> EvidenceItem.changeset(%{
          run_id: run.id,
          task_id: t_unknown.id,
          attempt_id: att.id,
          evidence_kind: "investigation_finding",
          certainty: "unknown",
          summary_redacted: "Unconfirmed evidence item #{idx}",
          source_ref: "snapshot:item-#{idx}",
          observed_at: now,
          scope_description: "Scope #{idx}",
          commit_sha: @head_sha,
          inputs_digest: String.duplicate(Integer.to_string(idx), 64),
          environment_digest: @env_digest,
          policy_version: 1,
          composite_binding_digest: String.duplicate(Integer.to_string(idx + 4), 64),
          applicability_status: "valid"
        })
        |> Repo.insert!()
      end

      {:ok, view, html} = live(conn, ~p"/runs/#{run.id}?view=graph")

      # Valid <nav> view switcher (NO invalid role="tablist")
      refute html =~ ~s(role="tablist")
      assert html =~ ~r/<nav[^>]*aria-label="Task view mode"/
      assert html =~ ~r/id="view-toggle-graph"[^>]*aria-current="page"/

      # Continuing Checks links preserve ?view=graph
      assert html =~ ~s(/runs/#{run.id}?view=graph&amp;task=#{t_running.id})

      # Header metadata displays deadline/time limit, PR URL/ref, empty per-model credits copy, and CopyToClipboard hooks
      assert html =~ ~s(id="run-deadline-meta")
      assert html =~ "30m"
      assert html =~ ~s(id="run-pr-meta")
      assert html =~ "https://github.com/acme/runlive-polish-proj/pull/99"
      assert html =~ "feature/polish-99"
      assert html =~ "0.0000 cr reported yet"
      assert html =~ ~s(phx-hook="CopyToClipboard")
      assert html =~ ~s(id="run-header-base-sha-copy")

      # Effort mismatch blocker deduplicated (no duplicate synthetic "effort-mismatch-blocker" copy alongside pending decision)
      refute html =~ "ACP reasoning effort mismatch (zero silent Opus spend)"
      assert count_occurrences(html, "Resolve effort mismatch") == 1

      # Unknown evidence overflow indicator (+1 more)
      assert html =~ "+1 more unconfirmed evidence item"

      # Committed events details defaults collapsed (no open attribute)
      assert html =~ ~s(<details id="run-events-details">)
      refute html =~ ~r/<details[^>]*id="run-events-details"[^>]*open/

      # Zero raw inspect tuples or literal backticks leaked
      refute html =~ "`"
      refute html =~ "Elixir.Beam"

      # Open task inspector drawer -> FocusDrawer hook + beam-drawer-panel + data-drawer-close
      drawer_html = view |> element("#dag-node-#{t_unknown.id}") |> render_click()
      assert drawer_html =~ ~s(id="task-inspector-drawer")
      assert drawer_html =~ ~s(phx-hook="FocusDrawer")
      assert drawer_html =~ "beam-drawer-panel"
      assert drawer_html =~ "data-drawer-close"

      # Live form preservation across incoming :run_event PubSub updates
      view
      |> form("#queue-correction-form", correction: %{note: "Draft correction note in progress"})
      |> render_change()

      view |> element("#toggle-snapshot-btn") |> render_click()

      view
      |> form("#attach-snapshot-form",
        snapshot: %{
          name: "draft-dns.json",
          source_ref: "snapshot://local/draft-dns",
          notes: "Typed before live event"
        }
      )
      |> render_change()

      live_event =
        Events.append_event!(run.id, %{
          event_type: "heartbeat_progress",
          entity_type: "run",
          entity_id: run.id,
          actor: "system",
          payload: %{status: "running", step: 1}
        })

      Events.broadcast_after_commit(live_event)

      after_event_html = render(view)
      assert after_event_html =~ "Draft correction note in progress"
      assert after_event_html =~ "draft-dns.json"
      assert after_event_html =~ "snapshot://local/draft-dns"
      assert after_event_html =~ "Typed before live event"
      assert after_event_html =~ "status=running"
    end

    test "SetupLive probes Kiro ACP asynchronously and preserves #preflight-diagnostics-details across form edits",
         %{conn: conn, state_dir: state_dir} do
      orig_acp_client = Application.get_env(:beam, :acp_client)
      orig_kiro_exe = Application.get_env(:beam, :kiro_executable)

      elixir_exe = System.find_executable("elixir")
      fake_stdio_script = Path.expand("../../support/fake_acp_stdio.exs", __DIR__)
      wrapper_path = Path.join(state_dir, "fake_kiro_wrapper.sh")

      File.write!(wrapper_path, """
      #!/bin/sh
      if [ "$1" = "--version" ]; then
        echo "kiro-cli 1.9.0-test"
        exit 0
      fi
      exec "#{elixir_exe}" "#{fake_stdio_script}" --mode=v3
      """)

      File.chmod!(wrapper_path, 0o755)
      Application.put_env(:beam, :acp_client, Beam.ACP.KiroPort)
      Application.put_env(:beam, :kiro_executable, wrapper_path)

      on_exit(fn ->
        Application.put_env(:beam, :acp_client, orig_acp_client)

        if is_nil(orig_kiro_exe) do
          Application.delete_env(:beam, :kiro_executable)
        else
          Application.put_env(:beam, :kiro_executable, orig_kiro_exe)
        end
      end)

      {:ok, view, _initial_html} = live(conn, ~p"/setup")
      probed_html = render_async(view, 10_000)

      assert probed_html =~ "kiro-cli 1.9.0-test"
      assert probed_html =~ "authenticated"
      assert probed_html =~ "ACP v3"
      assert probed_html =~ "haiku_5_5"
      assert probed_html =~ "default, low, max"

      # Expand #preflight-diagnostics-details via LiveView toggle; typing into #project-form must keep it open
      refute probed_html =~ ~r/<details[^>]*id="preflight-diagnostics-details"[^>]*open/

      expanded_html = view |> element("#preflight-status-bar") |> render_click()
      assert expanded_html =~ ~r/<details[^>]*id="preflight-diagnostics-details"[^>]*open/

      after_type_html =
        view
        |> form("#project-form", project: %{name: "keep-details-open"})
        |> render_change()

      assert after_type_html =~ ~r/<details[^>]*id="preflight-diagnostics-details"[^>]*open/

      # Explicit Re-run Preflight runs async ACP probe cleanly too
      _ = render_click(view, "rerun_preflight")
      rerun_html = render_async(view, 10_000)
      assert rerun_html =~ "ACP v3"
      assert rerun_html =~ "authenticated"
    end

    test "NewRunLive rejects blank pr_ref in pr_review mode, previews non-bare local repos, and attaches host_path snapshots",
         %{conn: conn, operator: operator} do
      fixture = GitFixture.create_repo()
      on_exit(fn -> GitFixture.cleanup(fixture) end)

      # Register non-bare local working tree (contains .git/HEAD, not bare HEAD)
      project =
        create_project!(operator, %{
          name: "non-bare-worktree-proj",
          repo_url: fixture.work_path,
          default_branch: fixture.default_branch
        })

      {:ok, view, preview_html} = live(conn, ~p"/runs/new?project_id=#{project.id}")
      # Non-bare local repo resolves exact base SHA in pre-launch preview
      assert preview_html =~ fixture.base_sha
      assert preview_html =~ String.slice(fixture.base_sha, 0, 7)

      # Submitting mode=pr_review with blank pr_ref is rejected cleanly with 0 runs created
      err_html =
        view
        |> form("#new-run-form",
          run: %{
            project_id: project.id,
            mode: "pr_review",
            goal: "Review PR https://github.com/acme/non-bare-worktree-proj/pull/77",
            pr_ref: ""
          }
        )
        |> render_submit()

      assert err_html =~ ~s(id="new-run-error")
      assert err_html =~ "PR Head Ref / Branch"
      assert Repo.aggregate(Run, :count) == 0

      # Submitting goal run with local snapshot path includes "host_path" in data_sources_json
      view
      |> form("#new-run-form",
        run: %{
          project_id: project.id,
          mode: "goal",
          include_snapshot: "true"
        }
      )
      |> render_change()

      assert {:error, {:live_redirect, %{to: "/runs/" <> run_id}}} =
               view
               |> form("#new-run-form",
                 run: %{
                   project_id: project.id,
                   mode: "goal",
                   goal: "Investigate non-bare repo with local snapshot",
                   include_snapshot: "true",
                   snapshot_name: "local-fixture.json",
                   snapshot_ref: "/snapshots/local-fixture.json"
                 }
               )
               |> render_submit()

      RunSupervisor.stop_run(run_id)
      created_run = Runs.get_run!(run_id)
      sources = Jason.decode!(created_run.data_sources_json)

      assert Enum.any?(sources, fn s ->
               s["name"] == "local-fixture.json" and
                 s["host_path"] == "/snapshots/local-fixture.json"
             end)
    end

    test "RunLive resolve_effort_mismatch clears effort_mismatch_json, updates fallback policy, unblocks task, and keeps #run-events-details open",
         %{conn: conn, operator: operator} do
      project = create_project!(operator, %{name: "effort-resolve-proj"})

      run =
        create_run!(operator, project, %{
          goal: "Verify effort mismatch resolution and persistent details"
        })

      {:ok, rev} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{
              "id" => "blocked_by_effort",
              "kind" => "investigate",
              "objective" => "Blocked on ACP effort mismatch",
              "deliverable" => "Finding"
            }
          ]
        })

      [task] = rev.tasks
      now = Validations.utc_now_usec()
      now_iso = Validations.iso8601_usec(now)

      mismatch_json =
        Jason.encode!(%{
          "requested_effort" => "max",
          "active_effort" => "default",
          "message" => "Haiku Max effort unavailable; blocked pending operator fallback."
        })

      # Set effort_mismatch_json and move task to awaiting_approval WITHOUT pre-creating PendingDecision
      Repo.query!(
        "UPDATE runs SET effort_mismatch_json = ?1, effort_fallback_policy = 'block_and_ask', updated_at = ?2 WHERE id = ?3",
        [mismatch_json, now_iso, run.id]
      )

      Repo.query!(
        "UPDATE tasks SET status = 'awaiting_approval', updated_at = ?1 WHERE id = ?2",
        [now_iso, task.id]
      )

      # Seed > 50 run events so "Show all events" button renders
      for i <- 1..210 do
        Events.append_event!(run.id, %{
          event_type: "bulk_event_#{i}",
          entity_type: "run",
          entity_id: run.id,
          actor: "system",
          payload: %{idx: i}
        })
      end

      {:ok, view, html} = live(conn, ~p"/runs/#{run.id}")
      assert html =~ ~s(id="effort-mismatch-alert")

      # Click "Resolve effort mismatch" -> creates + approves PendingDecision, clears effort_mismatch_json, unblocks task!
      resolved_html =
        view
        |> element("button[phx-click='resolve_effort_mismatch']")
        |> render_click()

      refute resolved_html =~ ~s(id="effort-mismatch-alert")
      reloaded_run = Runs.get_run!(run.id)
      assert reloaded_run.effort_mismatch_json == nil
      assert reloaded_run.effort_fallback_policy == "downgrade_to_haiku_standard"
      assert Repo.get!(Task, task.id).status == "ready"

      # Open #run-events-details, click "Show all events", and send a live :run_event -> details MUST stay open!
      open_html = view |> element("#run-events-summary") |> render_click()
      assert open_html =~ ~r/<details[^>]*id="run-events-details"[^>]*open/

      all_events_html = view |> element("#toggle-all-events-btn") |> render_click()
      assert all_events_html =~ ~r/<details[^>]*id="run-events-details"[^>]*open/
      assert all_events_html =~ "Showing all"
      refute all_events_html =~ ">bulk_event_1<"
      older = view |> element("button[phx-click=older_events]") |> render_click()
      assert older =~ ">bulk_event_1<"
      view |> element("button[phx-click=latest_events]") |> render_click()

      live_ev =
        Events.append_event!(run.id, %{
          event_type: "after_open_event",
          entity_type: "run",
          entity_id: run.id,
          actor: "system",
          payload: %{step: 99}
        })

      Events.broadcast_after_commit(live_ev)

      after_live_html = render(view)
      assert after_live_html =~ ~r/<details[^>]*id="run-events-details"[^>]*open/
      assert after_live_html =~ "after_open_event"

      # Attach snapshot with local path includes "host_path"
      view |> element("#toggle-snapshot-btn") |> render_click()

      view
      |> form("#attach-snapshot-form",
        snapshot: %{
          name: "live-host-snap.json",
          source_ref: "/snapshots/live-host-snap.json",
          notes: "Host path check"
        }
      )
      |> render_submit()

      sources = Runs.get_run!(run.id).data_sources_json |> Jason.decode!()

      assert Enum.any?(sources, fn s ->
               s["name"] == "live-host-snap.json" and
                 s["host_path"] == "/snapshots/live-host-snap.json"
             end)
    end
  end

  # ---------------------------------------------------------------------------
  # Test Helpers
  # ---------------------------------------------------------------------------

  defp create_project!(operator, overrides \\ %{}) do
    {:ok, project} =
      Projects.create_project(
        Map.merge(
          %{
            name: "ui-proj-#{System.unique_integer([:positive, :monotonic])}",
            repo_url: "https://github.com/acme/ui-test.git"
          },
          overrides
        ),
        operator
      )

    project
  end

  defp create_run!(operator, project, overrides \\ %{}) do
    params =
      Map.merge(
        %{
          project_id: project.id,
          mode: "goal",
          goal: "Test run goal",
          base_commit_sha: @base_sha,
          head_commit_sha: @head_sha,
          environment_digest: @env_digest,
          creation_request_id: Validations.uuid7()
        },
        overrides
      )

    {:ok, run} = Runs.create_and_start_run(params, operator, start_server: false)
    run
  end

  defp stop_all_run_servers do
    if Process.whereis(RunSupervisor) != nil do
      RunSupervisor.which_runs()
      |> Enum.each(&RunSupervisor.stop_run/1)
    end
  rescue
    _ -> :ok
  end

  defp count_occurrences(haystack, needle) do
    haystack
    |> String.split(needle)
    |> length()
    |> Kernel.-(1)
  end
end
