defmodule Beam.RunsAndWorkersTest do
  use Beam.DataCase, async: false

  alias Beam.{Approvals, Auth, Budget, Events, Projects, Repo, Runs, RunSupervisor, Scheduler}
  alias Beam.ACP.FakePeer
  alias Beam.Auth.LocalSession
  alias Beam.Git.FakeProvider
  alias Beam.Runs.RunServer
  alias Beam.Sandbox.Runners.FakeRunner

  alias Beam.Schemas.{
    EvidenceItem,
    PendingDecision,
    ResourceLock,
    Run,
    TaskAttempt,
    TaskWriteReservation,
    Validations
  }

  alias Beam.Schemas.Task, as: OrchTask
  alias Beam.TestSupport.GitFixture
  alias Beam.Workers.WorkerServer
  alias Beam.Workflow.RevisionEngine

  @base_sha String.duplicate("a", 40)
  @head_sha String.duplicate("b", 40)
  @env_digest String.duplicate("e", 64)

  defp authorized_operator do
    {:ok, _} = LocalSession.ensure_initialized()
    token = LocalSession.read_operator_token()
    {:ok, operator} = Auth.authenticate_token(token)
    operator
  end

  defp create_project!(operator, overrides \\ %{}) do
    {:ok, project} =
      Projects.create_project(
        Map.merge(
          %{
            name: "runs-proj-#{System.unique_integer([:positive, :monotonic])}",
            repo_url: "https://github.com/acme/runs.git"
          },
          overrides
        ),
        operator
      )

    project
  end

  describe "Runs context: active_run_slot lock & creation_request_id dedup (M2)" do
    test "enforces operator auth, idempotent creation_request_id, one-active-run lock, and terminal release" do
      operator = authorized_operator()
      project = create_project!(operator)

      assert_raise Auth.UnauthorizedError, fn ->
        Runs.create_and_start_run(
          %{project_id: project.id, mode: "goal", goal: "Unauthorized"},
          nil,
          start_server: false
        )
      end

      req_id = Validations.uuid7()

      params = %{
        project_id: project.id,
        mode: "goal",
        goal: "Investigate timeout bug",
        base_commit_sha: @base_sha,
        head_commit_sha: @head_sha,
        environment_digest: @env_digest,
        creation_request_id: req_id
      }

      assert {:ok, run1} = Runs.create_and_start_run(params, operator, start_server: false)
      assert run1.status == "running"
      assert Repo.get!(ResourceLock, "active_run_slot").owner_run_id == run1.id
      assert Runs.get_active_run().id == run1.id

      # Duplicate submission with identical creation_request_id replays idempotently
      assert {:ok, run1_replay} = Runs.create_and_start_run(params, operator, start_server: false)
      assert run1_replay.id == run1.id
      assert length(Runs.list_runs(project_id: project.id)) == 1

      for field <- [:paths, :affected_systems] do
        assert {:error, :request_id_conflict} =
                 Runs.create_and_start_run(Map.put(params, field, ["payments"]), operator,
                   start_server: false
                 )
      end

      # Reusing creation_request_id with altered payload returns :request_id_conflict
      assert {:error, :request_id_conflict} =
               Runs.create_and_start_run(
                 Map.put(params, :goal, "Tampered goal"),
                 operator,
                 start_server: false
               )

      # Distinct second active run is rejected while first run holds active_run_slot
      assert {:error, :active_run_already_in_progress} =
               Runs.create_and_start_run(
                 Map.merge(params, %{
                   goal: "Second concurrent run",
                   creation_request_id: Validations.uuid7()
                 }),
                 operator,
                 start_server: false
               )

      # Pause & resume preserve active_run_slot
      {:ok, paused} = Runs.pause_run(run1.id, operator)
      assert paused.status == "paused"
      assert paused.pause_new_work == true

      {:ok, resumed} = Runs.resume_run(run1.id, operator)
      assert resumed.status == "running"
      assert resumed.pause_new_work == false

      # Completing run1 atomically releases active_run_slot -> second run now succeeds
      {:ok, completed} = Runs.complete_run(run1.id, operator)
      assert completed.status == "completed"
      assert Repo.get!(ResourceLock, "active_run_slot").owner_run_id == nil

      assert {:ok, run2} =
               Runs.create_and_start_run(
                 Map.merge(params, %{
                   goal: "Second run after completion",
                   creation_request_id: Validations.uuid7()
                 }),
                 operator,
                 start_server: false
               )

      assert run2.id != run1.id
      assert Repo.get!(ResourceLock, "active_run_slot").owner_run_id == run2.id

      # Cancel also releases active_run_slot
      {:ok, cancelled} = Runs.cancel_run(run2.id, operator)
      assert cancelled.status == "cancelled"
      assert Repo.get!(ResourceLock, "active_run_slot").owner_run_id == nil
    end

    @tag :wal_db
    test "two concurrent create_and_start_run calls race cleanly under real SQLite WAL" do
      with_wal_db(fn repo_pid ->
        operator = authorized_operator()
        project = create_project!(operator)

        tasks =
          for i <- 1..2 do
            Task.async(fn ->
              Repo.put_dynamic_repo(repo_pid)

              Runs.create_and_start_run(
                %{
                  project_id: project.id,
                  mode: "goal",
                  goal: "Concurrent run #{i}",
                  base_commit_sha: @base_sha,
                  head_commit_sha: @head_sha,
                  environment_digest: @env_digest,
                  creation_request_id: Validations.uuid7()
                },
                operator,
                start_server: false,
                broadcast: false
              )
            end)
          end

        results = Task.await_many(tasks, 10_000)
        winners = Enum.filter(results, &match?({:ok, %Run{}}, &1))
        losers = Enum.filter(results, &match?({:error, :active_run_already_in_progress}, &1))

        assert length(winners) == 1
        assert length(losers) == 1
      end)
    end
  end

  describe "WorkerServer & RunServer read-only Haiku investigation & accepted_unknown (M2)" do
    test "Haiku investigates read-only GitFixture snapshot, leaves cited finding, and survives state reload" do
      operator = authorized_operator()
      fixture = GitFixture.create_repo()
      on_exit(fn -> GitFixture.cleanup(fixture) end)

      project =
        create_project!(operator, %{
          repo_url: fixture.bare_path,
          default_branch: fixture.default_branch
        })

      {:ok, run} =
        Runs.create_and_start_run(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "Find greeting implementation in fixture repo",
            creation_request_id: Validations.uuid7()
          },
          operator,
          start_server: false
        )

      assert run.base_commit_sha == fixture.base_sha
      assert run.run_branch == "refs/beam/runs/#{run.id}"

      {:ok, rev} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{
              "id" => "find_greeting",
              "kind" => "investigate",
              "objective" => "Locate greeting function and cite file:line",
              "deliverable" => "Cited finding"
            }
          ]
        })

      [task] = rev.tasks
      assert task.requires_worktree == false
      assert task.write_paths_json == "[]"

      {:ok, claimed} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      scenario = %{
        responses: [
          %{
            "result_status" => "confirmed",
            "deliverable_summary" => "Sample.greeting/0 returns :ok in lib/sample.ex:2",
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

      worker_ref = Process.monitor(worker_pid)

      assert_receive {:worker_finished, att_id, {:ok, _}}, 5_000
      assert att_id == claimed.attempt.id
      assert_receive {:DOWN, ^worker_ref, :process, ^worker_pid, :normal}, 2_000
      refute Process.alive?(worker_pid)

      # Authoritative reload (simulating browser close & reopen) sees exact state & 1 attempt
      {:ok, {snapshot, snapshot_seq}} = Runs.get_run_snapshot(run.id)
      assert snapshot_seq == snapshot.run.last_event_seq
      assert length(snapshot.attempts) == 1

      [reloaded_task] = snapshot.tasks
      assert reloaded_task.status == "completed"
      assert reloaded_task.finding_status == "accepted_confirmed"

      [attempt] = snapshot.attempts
      assert attempt.process_status == "exited_ok"
      assert attempt.outcome_status == "completed_valid"
      assert attempt.worktree_path == nil
      assert is_binary(attempt.isolated_workdir)

      assert [%EvidenceItem{certainty: "confirmed", source_ref: "lib/sample.ex:2"}] =
               snapshot.evidence_items
    end

    test "accepted_unknown finding blocks downstream completed_confirmed dependency while unblocking completed_any_finding" do
      operator = authorized_operator()
      project = create_project!(operator)

      {:ok, run} =
        Runs.create_and_start_run(
          %{
            project_id: project.id,
            mode: "pr_review",
            goal: "Check live ALB traffic",
            base_commit_sha: @base_sha,
            head_commit_sha: @head_sha,
            environment_digest: @env_digest,
            creation_request_id: Validations.uuid7()
          },
          operator,
          start_server: false
        )

      assert run.read_only_mode == true

      {:ok, rev} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{
              "id" => "alb_telemetry",
              "kind" => "investigate",
              "objective" => "Check live ALB request telemetry",
              "deliverable" => "Traffic proof"
            },
            %{
              "id" => "needs_confirmed",
              "kind" => "investigate",
              "objective" => "Proceed only if live traffic confirmed",
              "deliverable" => "Report",
              "depends_on" => [
                %{"task_id" => "alb_telemetry", "satisfaction_mode" => "completed_confirmed"}
              ]
            },
            %{
              "id" => "accepts_unknown",
              "kind" => "investigate",
              "objective" => "Summarize known & unknown gaps",
              "deliverable" => "Summary",
              "depends_on" => [
                %{"task_id" => "alb_telemetry", "satisfaction_mode" => "completed_any_finding"}
              ]
            }
          ]
        })

      [t_alb, t_conf, t_any] = rev.tasks
      {:ok, claimed} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      assert claimed.task.id == t_alb.id

      unknown_scenario = %{
        responses: [
          %{
            "result_status" => "unknown",
            "deliverable_summary" => "No live ALB telemetry snapshot available",
            "citations" => [
              %{
                "source_ref" => "snapshot:missing",
                "scope" => "ALB live requests",
                "uncertainty" => "Attach a sanitized CloudWatch snapshot to confirm live traffic"
              }
            ]
          }
        ]
      }

      {:ok, _pid} =
        WorkerServer.start_link(claimed.attempt.id,
          notify_pid: self(),
          acp_opts: [adapter: FakePeer, scenario: unknown_scenario, use_default_supervisor: false]
        )

      assert_receive {:worker_finished, _, {:ok, _}}, 5_000

      reloaded_alb = Repo.get!(OrchTask, t_alb.id)
      assert reloaded_alb.status == "completed"
      assert reloaded_alb.finding_status == "accepted_unknown"

      # completed_any_finding is eligible; completed_confirmed remains blocked!
      {:ok, next_claim} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      assert next_claim.task.id == t_any.id

      assert {:noop, :no_eligible_task} =
               Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      assert Repo.get!(OrchTask, t_conf.id).status == "pending"
    end
  end

  describe "Scaling > 2 concurrent investigations while overlapping edits serialize & 429 throttle feedback (M5)" do
    @tag :wal_db
    test "runs > 2 concurrent read-only investigations while overlapping edits remain strictly serialized" do
      with_wal_db(fn repo_pid ->
        operator = authorized_operator()
        project = create_project!(operator)

        {:ok, run} =
          Runs.create_and_start_run(
            %{
              project_id: project.id,
              mode: "goal",
              goal: "Mixed parallel investigations and overlapping edits",
              base_commit_sha: @base_sha,
              head_commit_sha: @head_sha,
              environment_digest: @env_digest,
              creation_request_id: Validations.uuid7()
            },
            operator,
            start_server: false,
            broadcast: false
          )

        {:ok, _} =
          RevisionEngine.apply_proposal(
            run.id,
            %{
              "based_on_revision" => 0,
              "requested_workers" => 4,
              "tasks" => [
                %{
                  "id" => "inv_1",
                  "kind" => "investigate",
                  "objective" => "Investigate svc 1",
                  "deliverable" => "D1",
                  "priority" => 10
                },
                %{
                  "id" => "inv_2",
                  "kind" => "investigate",
                  "objective" => "Investigate svc 2",
                  "deliverable" => "D2",
                  "priority" => 10
                },
                %{
                  "id" => "inv_3",
                  "kind" => "investigate",
                  "objective" => "Investigate svc 3",
                  "deliverable" => "D3",
                  "priority" => 10
                },
                %{
                  "id" => "edit_1",
                  "kind" => "edit",
                  "objective" => "Edit shared file A",
                  "deliverable" => "Patch A",
                  "write_paths" => ["lib/shared.ex"],
                  "priority" => 20
                },
                %{
                  "id" => "edit_2",
                  "kind" => "edit",
                  "objective" => "Edit shared file B",
                  "deliverable" => "Patch B",
                  "write_paths" => ["lib/shared.ex"],
                  "priority" => 20
                }
              ]
            },
            broadcast: false
          )

        # Claim up to admission_limit 5: all 3 investigations + ONLY 1 of the 2 overlapping edits claim concurrently!
        {:ok, c1} = Scheduler.claim_next_task(run.id, admission_limit: 5, broadcast: false)
        {:ok, c2} = Scheduler.claim_next_task(run.id, admission_limit: 5, broadcast: false)
        {:ok, c3} = Scheduler.claim_next_task(run.id, admission_limit: 5, broadcast: false)
        {:ok, c4} = Scheduler.claim_next_task(run.id, admission_limit: 5, broadcast: false)

        # 2nd overlapping edit is strictly serialized by task_write_reservations!
        assert {:noop, :no_eligible_task} =
                 Scheduler.claim_next_task(run.id, admission_limit: 5, broadcast: false)

        claimed_keys = [c1, c2, c3, c4] |> Enum.map(& &1.task.logical_key) |> Enum.sort()
        assert claimed_keys == ["edit_1", "inv_1", "inv_2", "inv_3"]

        # Execute all 3 read-only investigations concurrently with delayed FakePeer responses
        parent = self()

        delayed_scenario = %{
          responses: [
            {:delayed, 60,
             %{
               "result_status" => "confirmed",
               "deliverable_summary" => "Done",
               "citations" => [%{"source_ref" => "lib/svc.ex:1"}]
             }}
          ]
        }

        worker_pids =
          for c <- [c1, c2, c3] do
            {:ok, pid} =
              WorkerServer.start_link(c.attempt.id,
                dynamic_repo: repo_pid,
                notify_pid: parent,
                acp_opts: [
                  adapter: FakePeer,
                  scenario: delayed_scenario,
                  use_default_supervisor: false
                ]
              )

            pid
          end

        # Verify all 3 (> 2!) workers are alive simultaneously
        alive_count = Enum.count(worker_pids, &Process.alive?/1)
        assert alive_count == 3

        for c <- [c1, c2, c3] do
          att_id = c.attempt.id
          assert_receive {:worker_finished, ^att_id, {:ok, _}}, 5_000
        end

        # All 3 workers settled exact reported credits (3 * 50_000) and released their 10k holds;
        # only unclaimed-execution edit_1's 15k hold remains outstanding until released.
        reloaded = Repo.get!(Run, run.id)
        assert reloaded.credits_reported_total_micros == 150_000
        assert reloaded.credits_estimated_outstanding_micros == 15_000

        assert {:ok, 15_000} = Budget.release_attempt_estimate_holds(Repo, run.id, c4.attempt.id)
        assert Repo.get!(Run, run.id).credits_estimated_outstanding_micros == 0
      end)
    end

    test "WorkerServer reports 429 throttle to Scheduler and re-queues task cleanly" do
      operator = authorized_operator()
      project = create_project!(operator)

      {:ok, sched_pid} =
        Scheduler.start_link(
          name: nil,
          initial_concurrency: 4,
          configured_max_workers: 4,
          schedulers_online: 4,
          enable_tick: false
        )

      {:ok, run} =
        Runs.create_and_start_run(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "Throttle test",
            base_commit_sha: @base_sha,
            head_commit_sha: @head_sha,
            environment_digest: @env_digest,
            creation_request_id: Validations.uuid7()
          },
          operator,
          start_server: false
        )

      {:ok, rev} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{
              "id" => "throttled_t",
              "kind" => "investigate",
              "objective" => "Rate limited call",
              "deliverable" => "D"
            }
          ]
        })

      [task] = rev.tasks
      {:ok, claimed} = Scheduler.claim_next_task(run.id, admission_limit: 4, broadcast: false)

      before_cap = Scheduler.status(sched_pid).provider_rate_limit_cap
      assert before_cap == 4

      {:ok, _pid} =
        WorkerServer.start_link(claimed.attempt.id,
          notify_pid: self(),
          scheduler_server: sched_pid,
          acp_opts: [
            adapter: FakePeer,
            scenario: %{responses: [{:throttled, 500}]},
            use_default_supervisor: false
          ]
        )

      assert_receive {:worker_finished, _, {:error, {:throttled, 500}}}, 5_000

      after_status = Scheduler.status(sched_pid)
      assert after_status.provider_rate_limit_cap == 2
      assert after_status.in_cooldown == true

      # Task was returned to ready for clean retry after cooldown
      reloaded_task = Repo.get!(OrchTask, task.id)
      assert reloaded_task.status == "ready"
      assert reloaded_task.active_attempt_id == nil
      assert Repo.get!(TaskAttempt, claimed.attempt.id).error_code == "rate_limited"

      # RunServer.notify_recovery/2 is safe even when RunServer is not running
      assert :ok == RunServer.notify_recovery(run.id)
    end
  end

  describe "Live non-blocking RunServer orchestration loop (P0-1, P1-2, P1-7)" do
    test "drives rev-0 planning -> task claiming -> worker execution -> follow-up amendment -> completion and slot release" do
      operator = authorized_operator()
      project = create_project!(operator)

      planner_scenario = %{
        responder: fn _req, peer_state ->
          case peer_state.spec.metadata[:based_on_revision] do
            0 ->
              %{
                "based_on_revision" => 0,
                "proposal_type" => "initial",
                "tasks" => [
                  %{
                    "id" => "initial_inv",
                    "kind" => "investigate",
                    "objective" => "Inspect initial symptom",
                    "deliverable" => "Initial finding"
                  }
                ]
              }

            1 ->
              %{
                "based_on_revision" => 1,
                "proposal_type" => "amendment",
                "operations" => [
                  %{
                    "op" => "create_task",
                    "task" => %{
                      "id" => "followup_inv",
                      "kind" => "investigate",
                      "objective" => "Investigate follow-up symptom",
                      "deliverable" => "Follow-up finding"
                    }
                  }
                ]
              }
          end
        end
      }

      worker_scenario = %{
        responder: fn _req, peer_state ->
          case peer_state.spec.metadata[:task_logical_key] do
            "initial_inv" ->
              %{
                "result_status" => "confirmed",
                "deliverable_summary" => "Found initial root cause; follow-up check needed",
                "citations" => [%{"source_ref" => "lib/app.ex:12", "scope" => "initial"}],
                "proposed_followups" => ["Verify follow-up caller in lib/caller.ex"]
              }

            "followup_inv" ->
              %{
                "result_status" => "confirmed",
                "deliverable_summary" => "Follow-up caller verified cleanly",
                "citations" => [%{"source_ref" => "lib/caller.ex:40", "scope" => "followup"}],
                "proposed_followups" => []
              }
          end
        end
      }

      {:ok, run} =
        Runs.create_and_start_run(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "Run end-to-end live orchestration loop",
            base_commit_sha: @base_sha,
            head_commit_sha: @head_sha,
            environment_digest: @env_digest,
            creation_request_id: Validations.uuid7()
          },
          operator,
          start_server: false
        )

      Phoenix.PubSub.subscribe(Beam.PubSub, Events.run_topic(run.id))

      {:ok, run_pid} =
        RunSupervisor.ensure_started(run.id,
          auto_plan: true,
          planner_acp_opts: [
            adapter: FakePeer,
            scenario: planner_scenario,
            use_default_supervisor: false
          ],
          acp_opts: [adapter: FakePeer, scenario: worker_scenario, use_default_supervisor: false]
        )

      on_exit(fn -> RunSupervisor.stop_run(run.id) end)
      mon_ref = Process.monitor(run_pid)

      assert_receive {:run_event, %{event_type: "run_completed"}}, 10_000
      assert_receive {:DOWN, ^mon_ref, :process, ^run_pid, :normal}, 5_000

      reloaded = Repo.get!(Run, run.id)
      assert reloaded.status == "completed"
      assert reloaded.current_plan_revision == 2
      assert reloaded.credits_estimated_outstanding_micros == 0
      assert reloaded.credits_reported_total_micros > 0
      assert Repo.get!(ResourceLock, "active_run_slot").owner_run_id == nil

      tasks =
        OrchTask
        |> where([t], t.run_id == ^run.id)
        |> order_by([t], asc: t.inserted_at)
        |> Repo.all()

      assert Enum.map(tasks, & &1.logical_key) == ["initial_inv", "followup_inv"]
      assert Enum.all?(tasks, &(&1.status == "completed"))
    end

    test "rejects already-consumed Opus reservation cleanly and gates Haiku planner turns against credit stop_cap" do
      operator = authorized_operator()
      project = create_project!(operator)

      # 1. Already-consumed Opus reservation returns {:error, {:reservation_already_consumed, "spent"}}
      {:ok, run} =
        Runs.create_and_start_run(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "Critical planner reservation dedup test",
            risk_category: "critical",
            base_commit_sha: @base_sha,
            head_commit_sha: @head_sha,
            environment_digest: @env_digest,
            creation_request_id: Validations.uuid7()
          },
          operator,
          start_server: false
        )

      decision_id = "opus_dup_#{Validations.uuid7()}"

      {:ok, res} =
        Budget.reserve_opus_turn(run.id, decision_id, "final_review",
          candidate_commit_sha: @head_sha
        )

      {:ok, _} = Budget.mark_turn_dispatched(res.id, verified_effort: "low")

      {:ok, _} =
        Budget.complete_opus_turn(res.id, %{
          approved: true,
          reported_credits_micros: 100_000,
          provider_usage_id: "u-dup-1"
        })

      {:ok, run_pid} =
        RunSupervisor.ensure_started(run.id,
          auto_plan: false,
          auto_start_claims: false,
          planner_acp_opts: [adapter: FakePeer, scenario: %{}, use_default_supervisor: false]
        )

      on_exit(fn -> RunSupervisor.stop_run(run.id) end)

      assert {:error, {:reservation_already_consumed, "spent"}} =
               RunServer.run_planner_turn(run_pid, phase: :final_review, decision_id: decision_id)

      {:ok, _} = Runs.cancel_run(run.id, operator)

      # 2. Haiku planner turn is blocked with :credit_threshold_reached when over stop_cap
      {:ok, capped_run} =
        Runs.create_and_start_run(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "Credit-capped Haiku planner test",
            base_commit_sha: @base_sha,
            head_commit_sha: @head_sha,
            environment_digest: @env_digest,
            credit_limit_micros: 8_000,
            credit_stop_threshold_bps: 8_000,
            creation_request_id: Validations.uuid7()
          },
          operator,
          start_server: false
        )

      {:ok, capped_pid} =
        RunSupervisor.ensure_started(capped_run.id,
          auto_plan: false,
          auto_start_claims: false,
          planner_acp_opts: [adapter: FakePeer, scenario: %{}, use_default_supervisor: false]
        )

      on_exit(fn -> RunSupervisor.stop_run(capped_run.id) end)

      # Effective stop cap is 8_000 micros; Haiku planner estimate is 10_000 -> blocked before dispatch!
      assert {:error, :credit_threshold_reached} =
               RunServer.run_planner_turn(capped_pid, phase: :planning)

      assert Repo.get!(Run, capped_run.id).credits_reported_total_micros == 0
    end
  end

  describe "WorkerServer cancellation, security, effort mismatch & full task kinds (P0-1, P0-2, P1-1, P2-1)" do
    test "WorkerServer.cancel/1 immediately interrupts an in-flight delayed ACP turn and releases credit holds" do
      operator = authorized_operator()
      project = create_project!(operator)

      {:ok, run} =
        Runs.create_and_start_run(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "In-flight worker cancellation test",
            base_commit_sha: @base_sha,
            head_commit_sha: @head_sha,
            environment_digest: @env_digest,
            creation_request_id: Validations.uuid7()
          },
          operator,
          start_server: false
        )

      {:ok, _rev} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{
              "id" => "slow_inv",
              "kind" => "investigate",
              "objective" => "Slow turn",
              "deliverable" => "D"
            }
          ]
        })

      {:ok, claimed} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      assert Repo.get!(Run, run.id).credits_estimated_outstanding_micros > 0

      slow_scenario = %{
        responses: [
          {:delayed, 10_000,
           %{"result_status" => "confirmed", "deliverable_summary" => "Too late"}}
        ]
      }

      {:ok, worker_pid} =
        WorkerServer.start_link(claimed.attempt.id,
          notify_pid: self(),
          acp_opts: [adapter: FakePeer, scenario: slow_scenario, use_default_supervisor: false]
        )

      # Wait deterministically until WorkerServer's linked child reports an active in-flight ACP turn
      assert :ok ==
               wait_until(
                 fn ->
                   if Process.alive?(worker_pid) do
                     st = :sys.get_state(worker_pid)
                     not is_nil(st.acp_pid) and not is_nil(st.current_turn_id)
                   else
                     false
                   end
                 end,
                 3_000
               )

      assert :ok == WorkerServer.cancel(worker_pid)

      att_id = claimed.attempt.id
      assert_receive {:worker_finished, ^att_id, {:ok, :cancelled}}, 2_000
      assert Repo.get!(TaskAttempt, att_id).process_status == "cancelled"
      assert Repo.get!(Run, run.id).credits_estimated_outstanding_micros == 0
    end

    test "WorkerServer refuses unbudgeted opus_5_5 dispatch and persists effort_mismatch_fallback PendingDecision on :block_and_ask" do
      operator = authorized_operator()
      project = create_project!(operator)

      {:ok, run} =
        Runs.create_and_start_run(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "Worker Opus guard & effort mismatch decision test",
            base_commit_sha: @base_sha,
            head_commit_sha: @head_sha,
            environment_digest: @env_digest,
            effort_fallback_policy: "block_and_ask",
            creation_request_id: Validations.uuid7()
          },
          operator,
          start_server: false
        )

      {:ok, rev} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{
              "id" => "opus_bypass_check",
              "kind" => "investigate",
              "objective" => "Check direct opus task guard",
              "deliverable" => "D"
            },
            %{
              "id" => "mismatch_task",
              "kind" => "investigate",
              "objective" => "Check haiku_max effort mismatch",
              "deliverable" => "D",
              "worker_profile" => "haiku_max_planner"
            }
          ]
        })

      [t_opus, t_mismatch] = rev.tasks

      # 1. Force worker_profile to opus_planner directly in SQLite and claim -> WorkerServer MUST refuse
      Repo.query!("UPDATE tasks SET worker_profile = 'opus_planner' WHERE id = ?1", [t_opus.id])
      now = Validations.utc_now_usec()

      att_opus =
        %TaskAttempt{}
        |> TaskAttempt.changeset(%{
          id: Validations.uuid7(),
          run_id: run.id,
          task_id: t_opus.id,
          attempt_number: 1,
          plan_revision: 1,
          worker_profile: "opus_planner",
          worker_node: "test_node",
          base_commit_sha: @base_sha,
          process_status: "starting",
          outcome_status: "in_progress",
          started_at: now,
          heartbeat_at: now
        })
        |> Repo.insert!()

      Repo.query!("UPDATE tasks SET status = 'claimed', active_attempt_id = ?1 WHERE id = ?2", [
        att_opus.id,
        t_opus.id
      ])

      {:ok, _wpid1} =
        WorkerServer.start_link(att_opus.id,
          notify_pid: self(),
          acp_opts: [adapter: FakePeer, scenario: %{}, use_default_supervisor: false]
        )

      att_opus_id = att_opus.id
      assert_receive {:worker_finished, ^att_opus_id, {:error, :unbudgeted_opus_forbidden}}, 3_000
      assert Repo.get!(TaskAttempt, att_opus_id).error_code == "unbudgeted_opus_forbidden"

      # 2. Claim haiku_max_planner task against FakePeer lacking "max" effort -> persists effort_mismatch_fallback decision
      {:ok, claimed_m} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      assert claimed_m.task.id == t_mismatch.id

      mismatch_scenario = %{
        available_models: ["haiku_5_5"],
        available_efforts: ["default", "low"]
      }

      {:ok, _wpid2} =
        WorkerServer.start_link(claimed_m.attempt.id,
          notify_pid: self(),
          acp_opts: [
            adapter: FakePeer,
            scenario: mismatch_scenario,
            use_default_supervisor: false
          ]
        )

      m_att_id = claimed_m.attempt.id
      assert_receive {:worker_finished, ^m_att_id, {:ok, {:effort_mismatch_blocked, _}}}, 3_000

      assert %PendingDecision{
               decision_kind: "effort_mismatch_fallback",
               status: "pending",
               task_id: task_id
             } =
               Repo.one(
                 from d in PendingDecision,
                   where: d.run_id == ^run.id and d.decision_kind == "effort_mismatch_fallback"
               )

      assert task_id == t_mismatch.id
    end

    test "WorkerServer executes reproduce -> edit -> verify -> publish end-to-end and auto-reconciles failed edits & rejects traversal" do
      operator = authorized_operator()
      fixture = GitFixture.create_bug_fixture()
      on_exit(fn -> GitFixture.cleanup(fixture) end)

      FakeRunner.reset()
      on_exit(fn -> FakeRunner.reset() end)

      {:ok, provider} = FakeProvider.start_link(name: nil)

      project =
        create_project!(operator, %{
          repo_url: fixture.bare_path,
          default_branch: fixture.default_branch,
          pr_automation_reaches_prod: "no",
          safe_publish_branch_prefix: "beam/",
          named_checks_json:
            Jason.encode!([
              %{
                "name" => "repro_check",
                "command" => ["elixir", "test/reproducer.exs"],
                "preapproved_offline" => true,
                "timeout_sec" => 30
              }
            ])
        })

      # Register fallback passing outcome first, then higher-priority failing baseline SHA outcome
      FakeRunner.script_outcome("repro_check", %{
        status: :passed,
        exit_code: 0,
        stdout: "PASS: apply_discount(1000, 10) == 900\n",
        stderr: ""
      })

      FakeRunner.script_outcome({"repro_check", fixture.base_sha}, %{
        status: :failed,
        exit_code: 1,
        stdout: "",
        stderr: "FAIL: expected 900, got 899\n"
      })

      {:ok, run} =
        Runs.create_and_start_run(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "Reproduce, fix, verify, and publish pricing discount bug",
            creation_request_id: Validations.uuid7()
          },
          operator,
          start_server: false
        )

      {:ok, rev1} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{
              "id" => "repro_1",
              "kind" => "reproduce",
              "check_name" => "repro_check",
              "objective" => "Reproduce off-by-one bug",
              "deliverable" => "Frozen reproducer failure"
            },
            %{
              "id" => "edit_traversal_fail",
              "kind" => "edit",
              "objective" => "Attempt disallowed traversal edit",
              "deliverable" => "Should fail and reconcile cleanly",
              "write_paths" => ["lib/pricing.ex"],
              "depends_on" => ["repro_1"],
              "priority" => 10
            },
            %{
              "id" => "verify_1",
              "kind" => "verify",
              "check_name" => "repro_check",
              "objective" => "Verify candidate passes frozen reproducer",
              "deliverable" => "Passing verification evidence",
              "depends_on" => [
                %{"task_id" => "edit_traversal_fail", "satisfaction_mode" => "integrated_edit"}
              ],
              "priority" => 20
            }
          ]
        })

      [t_repro, t_edit, t_verify] = rev1.tasks

      # 1. Execute reproduce via WorkerServer
      {:ok, c_repro} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      assert c_repro.task.id == t_repro.id

      {:ok, _} =
        WorkerServer.start_link(c_repro.attempt.id,
          notify_pid: self(),
          runner_opts: [runner: FakeRunner]
        )

      repro_att_id = c_repro.attempt.id
      assert_receive {:worker_finished, ^repro_att_id, {:ok, _}}, 5_000
      assert Repo.get!(OrchTask, t_repro.id).status == "completed"
      assert is_binary(Repo.get!(Run, run.id).frozen_reproducer_digest)

      # 2. Failed edit attempting path traversal via edit_hook is rejected AND auto-reconciles write reservations & worktree
      {:ok, c_edit_bad} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      assert c_edit_bad.task.id == t_edit.id

      {:ok, _} =
        WorkerServer.start_link(c_edit_bad.attempt.id,
          notify_pid: self(),
          edit_hook: fn _wt, _task, _ctx -> {:file_edits, %{"../outside.txt" => "pwned"}} end
        )

      bad_att_id = c_edit_bad.attempt.id

      assert_receive {:worker_finished, ^bad_att_id, {:error, :parent_traversal_not_allowed}},
                     5_000

      bad_att = Repo.get!(TaskAttempt, bad_att_id)
      assert bad_att.reconciliation_status in ["reconciled_discarded", "reconciled_clean"]
      assert is_nil(bad_att.worktree_path) or not File.exists?(bad_att.worktree_path)

      active_res_count =
        TaskWriteReservation
        |> where([r], r.task_id == ^t_edit.id and r.is_active == true)
        |> Repo.aggregate(:count, :id)

      assert active_res_count == 0
      # Reconciler returned task to ready (attempt_count 1 < max_attempts)
      assert Repo.get!(OrchTask, t_edit.id).status == "ready"

      # 2b. FakePeer scripted file_edits traversal is also rejected & reconciled without host write
      {:ok, c_edit_peer_bad} =
        Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      assert c_edit_peer_bad.task.id == t_edit.id

      traversal_peer_scenario = %{
        responses: [
          %{"file_edits" => %{"../escape_peer.txt" => "should never be written"}}
        ]
      }

      {:ok, _} =
        WorkerServer.start_link(c_edit_peer_bad.attempt.id,
          notify_pid: self(),
          acp_opts: [
            adapter: FakePeer,
            scenario: traversal_peer_scenario,
            use_default_supervisor: false
          ]
        )

      peer_bad_att_id = c_edit_peer_bad.attempt.id

      assert_receive {:worker_finished, ^peer_bad_att_id,
                      {:error, {:invalid_scripted_file_edit, "../escape_peer.txt", _}}},
                     5_000

      assert Repo.get!(OrchTask, t_edit.id).status == "ready"

      # 3. Retry edit cleanly via WorkerServer + contained edit_hook -> integrates candidate commit!
      {:ok, c_edit_ok} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      assert c_edit_ok.task.id == t_edit.id

      fixed_pricing = """
      defmodule FixturePricing do
        def apply_discount(cents, pct) when is_integer(cents) and is_integer(pct) do
          if pct > 0, do: cents - div(cents * pct, 100), else: cents
        end
      end
      """

      {:ok, _} =
        WorkerServer.start_link(c_edit_ok.attempt.id,
          notify_pid: self(),
          edit_hook: fn _wt, _task, _ctx ->
            {:file_edits, %{"lib/pricing.ex" => fixed_pricing}}
          end
        )

      ok_edit_att_id = c_edit_ok.attempt.id
      assert_receive {:worker_finished, ^ok_edit_att_id, {:ok, _}}, 5_000
      assert Repo.get!(OrchTask, t_edit.id).status == "completed"
      candidate_sha = Repo.get!(Run, run.id).candidate_commit_sha
      assert is_binary(candidate_sha) and candidate_sha != fixture.base_sha

      # 4. Execute verify via WorkerServer against candidate commit
      {:ok, c_verify} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      assert c_verify.task.id == t_verify.id

      {:ok, _} =
        WorkerServer.start_link(c_verify.attempt.id,
          notify_pid: self(),
          runner_opts: [runner: FakeRunner]
        )

      ver_att_id = c_verify.attempt.id
      assert_receive {:worker_finished, ^ver_att_id, {:ok, _}}, 5_000
      assert Repo.get!(OrchTask, t_verify.id).status == "completed"

      # 5. Admit publish task -> creates git_publish_pr decision -> operator approves -> WorkerServer publishes Draft PR!
      {:ok, rev2} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 1,
          "operations" => [
            %{
              "op" => "create_task",
              "task" => %{
                "id" => "publish_1",
                "kind" => "publish",
                "objective" => "Publish verified Draft PR",
                "deliverable" => "Draft PR URL"
              }
            }
          ]
        })

      [t_pub] = rev2.tasks
      assert t_pub.status == "awaiting_approval"

      [pub_dec] =
        PendingDecision
        |> where(
          [d],
          d.run_id == ^run.id and d.task_id == ^t_pub.id and d.decision_kind == "git_publish_pr"
        )
        |> Repo.all()

      assert {:ok, _} =
               Approvals.decide(
                 operator,
                 pub_dec.id,
                 :approve_once,
                 %{expected_binding_digest: pub_dec.request_binding_digest}
               )

      assert Repo.get!(OrchTask, t_pub.id).status == "ready"

      {:ok, c_pub} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      assert c_pub.task.id == t_pub.id

      {:ok, _} =
        WorkerServer.start_link(c_pub.attempt.id,
          notify_pid: self(),
          publish_opts: [adapter: FakeProvider, server: provider]
        )

      pub_att_id = c_pub.attempt.id
      assert_receive {:worker_finished, ^pub_att_id, {:ok, %{pr: pr}}}, 5_000
      assert pr.draft == true
      assert FakeProvider.create_pr_count(provider) == 1
      assert Repo.get!(OrchTask, t_pub.id).status == "completed"
    end
  end

  describe "Runs context regressions (P1-18, P1-19, P1-21, P2-4, P2-7, P2-11)" do
    test "get_run_state/2 returns latest 200 events and preserves critical compliance events past seq 200" do
      operator = authorized_operator()
      project = create_project!(operator)

      {:ok, run} =
        Runs.create_and_start_run(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "Event window preservation test",
            base_commit_sha: @base_sha,
            head_commit_sha: @head_sha,
            environment_digest: @env_digest,
            creation_request_id: Validations.uuid7()
          },
          operator,
          start_server: false
        )

      # create_and_start_run created seq 1..2; append 210 more -> seq 3..212
      for i <- 1..210 do
        ev_type = if i == 1, do: "local_branch_delivered", else: "heartbeat_note"

        Events.append_event!(run.id, %{
          event_type: ev_type,
          entity_type: "run",
          entity_id: run.id,
          actor: "test",
          payload: %{idx: i}
        })
      end

      {:ok, state} = Runs.get_run_state(run.id)
      seqs = Enum.map(state.events, & &1.seq)

      assert length(state.events) == 201
      assert hd(state.events).seq == 3
      assert hd(state.events).event_type == "local_branch_delivered"
      assert List.last(seqs) == 212
      assert Enum.member?(seqs, 13)
      refute Enum.member?(seqs, 12)
    end

    test "attach_snapshot normalizes path -> host_path, unblocks blocked task, and broadcasts :approvals_updated" do
      operator = authorized_operator()
      project = create_project!(operator)

      {:ok, run} =
        Runs.create_and_start_run(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "Snapshot attachment unblocks blocked task",
            base_commit_sha: @base_sha,
            head_commit_sha: @head_sha,
            environment_digest: @env_digest,
            creation_request_id: Validations.uuid7()
          },
          operator,
          start_server: false
        )

      {:ok, rev} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{
              "id" => "blocked_t",
              "kind" => "investigate",
              "objective" => "Need fixture",
              "deliverable" => "D"
            }
          ]
        })

      [task] = rev.tasks

      {:ok, dec} =
        Approvals.create_request(%{
          run_id: run.id,
          task_id: task.id,
          decision_kind: "scope_expansion",
          action_type: "scope_expansion",
          resource_canonical: %{"path" => "fixtures/sample.json"},
          exact_operation: "Read fixture"
        })

      Repo.query!(
        "UPDATE tasks SET status = 'blocked', finding_status = 'unverified' WHERE id = ?1",
        [task.id]
      )

      Repo.query!("UPDATE runs SET status = 'blocked' WHERE id = ?1", [run.id])

      Phoenix.PubSub.subscribe(Beam.PubSub, Events.approvals_topic())

      {:ok, updated_run} =
        Runs.attach_snapshot(
          run.id,
          %{
            "label" => "Sanitized DB fixture",
            "path" => "/tmp/sanitized_fixture.json",
            "attached_from_decision_id" => dec.id
          },
          operator
        )

      assert updated_run.status == "running"
      [src] = Jason.decode!(updated_run.data_sources_json)
      assert src["host_path"] == "/tmp/sanitized_fixture.json"

      reloaded_task = Repo.get!(OrchTask, task.id)
      assert reloaded_task.status == "ready"
      [task_ref] = Jason.decode!(reloaded_task.input_refs_json)
      assert task_ref["host_path"] == "/tmp/sanitized_fixture.json"

      assert Repo.get!(PendingDecision, dec.id).status == "invalidated"
      assert_receive {:approvals_updated, %{event_type: "decision_invalidated"}}, 2_000
    end

    test "rerun_checks validates check names before claiming slot and replays request_id idempotently" do
      operator = authorized_operator()

      project =
        create_project!(operator, %{
          named_checks_json:
            Jason.encode!([
              %{
                "name" => "unit_fast",
                "command" => ["mix", "test"],
                "preapproved_offline" => true
              }
            ])
        })

      {:ok, hist} =
        Runs.create_and_start_run(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "Historical baseline run",
            base_commit_sha: @base_sha,
            head_commit_sha: @head_sha,
            environment_digest: @env_digest,
            creation_request_id: Validations.uuid7()
          },
          operator,
          start_server: false
        )

      {:ok, _} = Runs.complete_run(hist.id, operator)
      assert Repo.get!(ResourceLock, "active_run_slot").owner_run_id == nil

      # Unregistered check rejected BEFORE acquiring active_run_slot
      assert {:error, %{code: :unregistered_check}} =
               Runs.rerun_checks(hist.id, %{check_names: ["nonexistent_check"]}, operator,
                 start_server: false
               )

      assert Repo.get!(ResourceLock, "active_run_slot").owner_run_id == nil
      assert length(Runs.list_runs(project_id: project.id)) == 1

      # Valid rerun with request_id replays cleanly without failing or creating a second run
      req_id = Validations.uuid7()

      assert {:ok, %{run: rerun1, tasks: [verify_task]}} =
               Runs.rerun_checks(
                 hist.id,
                 %{check_names: ["unit_fast"], request_id: req_id},
                 operator,
                 start_server: false
               )

      assert rerun1.id != hist.id
      assert rerun1.current_plan_revision == 1
      assert verify_task.kind == "verify"
      assert verify_task.check_name == "unit_fast"

      assert {:ok, %{run: rerun_replay, replayed: true, tasks: [_]}} =
               Runs.rerun_checks(
                 hist.id,
                 %{check_names: ["unit_fast"], request_id: req_id},
                 operator,
                 start_server: false
               )

      assert rerun_replay.id == rerun1.id
    end

    test "pr_review requires pr_ref or head_commit_sha, creation_request_id catches parameter drift, cancel_run cleans awaiting_integration, and queue_correction honors request_id" do
      operator = authorized_operator()
      fixture = GitFixture.create_repo()
      on_exit(fn -> GitFixture.cleanup(fixture) end)

      project =
        create_project!(operator, %{
          repo_url: fixture.bare_path,
          default_branch: fixture.default_branch
        })

      # 1. pr_review without pr_ref or head_commit_sha fails explicitly
      assert {:error, :missing_pr_ref} =
               Runs.create_and_start_run(
                 %{
                   project_id: project.id,
                   mode: "pr_review",
                   goal: "Review PR without ref",
                   creation_request_id: Validations.uuid7()
                 },
                 operator,
                 start_server: false
               )

      # 2. creation_request_id digest covers credit_limit_micros / time_limit_sec
      req_id = Validations.uuid7()

      base_params = %{
        project_id: project.id,
        mode: "goal",
        goal: "Digest coverage & cancel/correction test",
        credit_limit_micros: 2_000_000,
        time_limit_sec: 1_800,
        creation_request_id: req_id
      }

      {:ok, run} = Runs.create_and_start_run(base_params, operator, start_server: false)

      assert {:error, :request_id_conflict} =
               Runs.create_and_start_run(
                 Map.put(base_params, :credit_limit_micros, 9_999_999),
                 operator,
                 start_server: false
               )

      # 3. Lost active_run_slot race creates NO orphaned refs/beam/runs/<id> in local mirror
      assert {:error, :active_run_already_in_progress} =
               Runs.create_and_start_run(
                 Map.merge(base_params, %{
                   goal: "Loser run",
                   creation_request_id: Validations.uuid7()
                 }),
                 operator,
                 start_server: false
               )

      project_reloaded = Repo.get!(Beam.Schemas.Project, project.id)

      {refs_out, 0} =
        System.cmd(fixture.git_bin, [
          "--git-dir",
          project_reloaded.local_mirror_path,
          "for-each-ref",
          "--format=%(refname)",
          "refs/beam/runs"
        ])

      run_refs = refs_out |> String.split("\n", trim: true)
      assert run_refs == ["refs/beam/runs/#{run.id}"]

      # 4. queue_correction proposal honors request_id idempotently & rejects conflicts
      {:ok, rev1} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{
              "id" => "t_base",
              "kind" => "investigate",
              "objective" => "Base",
              "deliverable" => "D"
            }
          ]
        })

      [t_base] = rev1.tasks
      corr_req_id = Validations.uuid7()

      corr_params = %{
        "request_id" => corr_req_id,
        "based_on_revision" => 1,
        "operations" => [
          %{
            "op" => "create_task",
            "task" => %{
              "id" => "t_added",
              "kind" => "investigate",
              "objective" => "Added via correction",
              "deliverable" => "D2"
            }
          }
        ]
      }

      assert {:ok, %{revision_number: 2}} = Runs.queue_correction(run.id, corr_params, operator)

      assert {:ok, %{revision_number: 2, replayed: true}} =
               Runs.queue_correction(run.id, corr_params, operator)

      assert {:error, :request_id_conflict} =
               Runs.queue_correction(
                 run.id,
                 put_in(
                   corr_params,
                   ["operations", Access.at(0), "task", "objective"],
                   "Tampered objective"
                 ),
                 operator
               )

      # 5. cancel_run cancels awaiting_integration task, releases credit holds & active_run_slot
      {:ok, claimed} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      assert claimed.task.id == t_base.id
      Repo.query!("UPDATE tasks SET status = 'awaiting_integration' WHERE id = ?1", [t_base.id])
      assert Repo.get!(Run, run.id).credits_estimated_outstanding_micros > 0

      {:ok, cancelled} = Runs.cancel_run(run.id, operator)
      assert cancelled.status == "cancelled"
      assert Repo.get!(OrchTask, t_base.id).status == "cancelled"
      assert Repo.get!(Run, run.id).credits_estimated_outstanding_micros == 0
      assert Repo.get!(ResourceLock, "active_run_slot").owner_run_id == nil
    end
  end

  defp wait_until(fun, timeout_ms, step_ms \\ 15) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_until(fun, deadline, step_ms)
  end

  defp do_wait_until(fun, deadline, step_ms) do
    if fun.() do
      :ok
    else
      if System.monotonic_time(:millisecond) >= deadline do
        :timeout
      else
        Process.sleep(step_ms)
        do_wait_until(fun, deadline, step_ms)
      end
    end
  end
end
