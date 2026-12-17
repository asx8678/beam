defmodule Beam.RunsAndWorkersTest do
  use Beam.DataCase, async: false

  alias Beam.{Auth, Projects, Repo, Runs, Scheduler}
  alias Beam.ACP.FakePeer
  alias Beam.Auth.LocalSession
  alias Beam.Runs.RunServer

  alias Beam.Schemas.{
    EvidenceItem,
    ResourceLock,
    Run,
    TaskAttempt,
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
                 Map.merge(params, %{goal: "Second concurrent run", creation_request_id: Validations.uuid7()}),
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
                 Map.merge(params, %{goal: "Second run after completion", creation_request_id: Validations.uuid7()}),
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
              "depends_on" => [%{"task_id" => "alb_telemetry", "satisfaction_mode" => "completed_confirmed"}]
            },
            %{
              "id" => "accepts_unknown",
              "kind" => "investigate",
              "objective" => "Summarize known & unknown gaps",
              "deliverable" => "Summary",
              "depends_on" => [%{"task_id" => "alb_telemetry", "satisfaction_mode" => "completed_any_finding"}]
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
                %{"id" => "inv_1", "kind" => "investigate", "objective" => "Investigate svc 1", "deliverable" => "D1", "priority" => 10},
                %{"id" => "inv_2", "kind" => "investigate", "objective" => "Investigate svc 2", "deliverable" => "D2", "priority" => 10},
                %{"id" => "inv_3", "kind" => "investigate", "objective" => "Investigate svc 3", "deliverable" => "D3", "priority" => 10},
                %{"id" => "edit_1", "kind" => "edit", "objective" => "Edit shared file A", "deliverable" => "Patch A", "write_paths" => ["lib/shared.ex"], "priority" => 20},
                %{"id" => "edit_2", "kind" => "edit", "objective" => "Edit shared file B", "deliverable" => "Patch B", "write_paths" => ["lib/shared.ex"], "priority" => 20}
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
                acp_opts: [adapter: FakePeer, scenario: delayed_scenario, use_default_supervisor: false]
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
            %{"id" => "throttled_t", "kind" => "investigate", "objective" => "Rate limited call", "deliverable" => "D"}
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
end
