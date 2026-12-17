defmodule Beam.WorkflowAndDiscoveryTest do
  use Beam.DataCase, async: false

  alias Beam.{Repo, Scheduler}
  alias Beam.ACP.FakePeer
  alias Beam.Sandbox.Runner.CapabilityReport

  alias Beam.Schemas.{
    EvidenceItem,
    PendingDecision,
    PlanRevision,
    Project,
    Run,
    RunEvent,
    TaskAttempt,
    Validations
  }

  alias Beam.Schemas.Task, as: OrchTask
  alias Beam.Workflow.{FreshReviewer, LoopGuard, ProposalSchema, RevisionEngine}

  @base_sha String.duplicate("a", 40)
  @head_sha String.duplicate("b", 40)
  @env_digest String.duplicate("e", 64)

  defp seed_run!(run_overrides \\ %{}) do
    now = Validations.utc_now_usec()

    project =
      %Project{}
      |> Project.changeset(%{
        name: "wf-proj-#{System.unique_integer([:positive, :monotonic])}",
        repo_url: "https://github.com/acme/wf.git",
        named_checks_json: [
          %{
            "name" => "unit_tests",
            "command" => ["mix", "test"],
            "runner_profile" => "ex_sandbox_bwrap_offline",
            "preapproved_offline" => true
          }
        ]
      })
      |> Repo.insert!()

    run =
      %Run{}
      |> Run.changeset(
        Map.merge(
          %{
            project_id: project.id,
            mode: "goal",
            goal: "Dynamic discovery and workflow test",
            read_only_mode: false,
            base_commit_sha: @base_sha,
            head_commit_sha: @head_sha,
            environment_digest: @env_digest,
            status: "running",
            risk_category: "complex",
            opus_turn_allowance: 1,
            current_plan_revision: 0,
            credit_limit_micros: 10_000_000,
            time_limit_sec: 3600,
            deadline_at: DateTime.add(now, 3600, :second),
            policy_version_snapshot: project.policy_version
          },
          run_overrides
        )
      )
      |> Repo.insert!()

    %{project: project, run: run}
  end

  describe "ProposalSchema & 3-worker / 2-slot queueing (M3)" do
    test "ProposalSchema parses shorthand tasks and all 11 typed operations" do
      assert length(ProposalSchema.supported_operations()) == 11

      {:ok, parsed} =
        ProposalSchema.parse(%{
          "schema_version" => "1.0",
          "based_on_revision" => 0,
          "requested_workers" => 3,
          "tasks" => [
            %{"id" => "code", "kind" => "investigate", "objective" => "Inspect code", "deliverable" => "Findings"},
            %{"id" => "memory", "kind" => "investigate", "objective" => "Inspect memory", "deliverable" => "Findings"},
            %{"id" => "deployment", "kind" => "investigate", "objective" => "Inspect deploy", "deliverable" => "Findings"}
          ]
        })

      assert parsed.requested_workers == 3
      assert length(parsed.operations) == 4
      assert Enum.at(parsed.operations, 0)["op"] == "request_workers"
    end

    test "requesting 3 workers with admission_limit 2 runs 2 and queues 1 until slot release" do
      %{run: run} = seed_run!()

      {:ok, rev} =
        RevisionEngine.apply_proposal(
          run.id,
          %{
            "based_on_revision" => 0,
            "requested_workers" => 3,
            "tasks" => [
              %{"id" => "code", "kind" => "investigate", "objective" => "Check code paths", "deliverable" => "Report", "priority" => 10},
              %{"id" => "memory", "kind" => "investigate", "objective" => "Check memory usage", "deliverable" => "Report", "priority" => 20},
              %{"id" => "deployment", "kind" => "investigate", "objective" => "Check deployment config", "deliverable" => "Report", "priority" => 30}
            ]
          },
          planner_model: "haiku_max"
        )

      assert length(rev.tasks) == 3

      {:ok, c1} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      {:ok, c2} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      assert c1.task.logical_key == "code"
      assert c2.task.logical_key == "memory"

      # 3rd task stays queued at admission limit 2
      assert {:noop, :at_admission_limit} =
               Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      # Complete c1 -> releases slot -> deployment claims immediately
      {:ok, _} =
        RevisionEngine.record_task_completion(c1.task.id, c1.attempt.id, %{
          "result_status" => "confirmed",
          "deliverable_summary" => "Code checked",
          "citations" => [%{"source_ref" => "lib/app.ex:10", "scope" => "code"}]
        })

      {:ok, c3} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      assert c3.task.logical_key == "deployment"
    end
  end

  describe "7-consumer discovery fan-out without Opus (M3)" do
    test "Haiku Max amendment admits only the 5 missing consumer checks with 0 Opus turns spent" do
      %{run: run} = seed_run!(%{mode: "pr_review", read_only_mode: true})

      # Initial revision covers 2 of 7 consumers
      {:ok, _rev1} =
        RevisionEngine.apply_proposal(
          run.id,
          %{
            "based_on_revision" => 0,
            "tasks" => [
              %{"id" => "consumer_1", "kind" => "investigate", "objective" => "Verify consumer svc-1 contract", "deliverable" => "Report"},
              %{"id" => "consumer_2", "kind" => "investigate", "objective" => "Verify consumer svc-2 contract", "deliverable" => "Report"}
            ]
          },
          planner_model: "haiku_max"
        )

      # Discovery finds 7 consumers (2 already covered with identical normalized objective)
      seven_tasks =
        for i <- 1..7 do
          %{
            "id" => "disc_consumer_#{i}",
            "kind" => "investigate",
            "objective" => "  Verify consumer svc-#{i} contract  ",
            "deliverable" => "Consumer check report"
          }
        end

      {:ok, rev2} =
        RevisionEngine.apply_proposal(
          run.id,
          %{
            "based_on_revision" => 1,
            "proposal_type" => "amendment",
            "reason" => "Fan out across 7 discovered consumers",
            "tasks" => seven_tasks
          },
          planner_model: "haiku_max"
        )

      assert length(rev2.tasks) == 5
      assert length(rev2.skipped_duplicates) == 2
      assert Enum.map(rev2.tasks, & &1.logical_key) == [
               "disc_consumer_3",
               "disc_consumer_4",
               "disc_consumer_5",
               "disc_consumer_6",
               "disc_consumer_7"
             ]

      reloaded = Repo.get!(Run, run.id)
      assert reloaded.current_plan_revision == 2
      assert reloaded.opus_turns_spent == 0
      assert reloaded.opus_turns_reserved == 0

      dup_events =
        Repo.all(
          from e in RunEvent,
            where: e.run_id == ^run.id and e.event_type == "duplicate_task_rejected"
        )

      assert length(dup_events) == 2
    end
  end

  describe "Failure injections: stale revision, cycles, history immutability, unauthorized write/publish, late superseded result (M3)" do
    test "rejects stale revision, DAG cycles, completed-task supersede, and unauthorized write/publish" do
      %{run: run} = seed_run!()

      {:ok, rev1} =
        RevisionEngine.apply_proposal(
          run.id,
          %{
            "based_on_revision" => 0,
            "tasks" => [
              %{"id" => "t1", "kind" => "investigate", "objective" => "First check", "deliverable" => "D1"},
              %{"id" => "t2", "kind" => "investigate", "objective" => "Second check", "deliverable" => "D2", "depends_on" => ["t1"]}
            ]
          },
          planner_model: "haiku_max"
        )

      [t1, _t2] = rev1.tasks

      # 1. Stale revision rejected + persisted with revision_number: nil
      assert {:error, %{code: :stale_plan_revision}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 0,
                 "tasks" => [
                   %{"id" => "stale_t", "kind" => "investigate", "objective" => "Stale", "deliverable" => "D"}
                 ]
               })

      rejected_rev =
        Repo.one!(
          from p in PlanRevision,
            where: p.run_id == ^run.id and p.status == "rejected",
            limit: 1
        )

      assert rejected_rev.revision_number == nil

      # 2. Cycle via add_dependency (t1 -> t2 while t2 already depends on t1) rejected
      assert {:error, %{code: :dependency_cycle_detected}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 1,
                 "operations" => [
                   %{"op" => "add_dependency", "task_id" => "t1", "depends_on_task_id" => "t2"}
                 ]
               })

      # 3. Complete t1, then attempt to supersede completed task -> forbidden!
      {:ok, c1} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      {:ok, _} =
        RevisionEngine.record_task_completion(c1.task.id, c1.attempt.id, %{
          "result_status" => "confirmed",
          "deliverable_summary" => "Verified t1",
          "citations" => [%{"source_ref" => "lib/a.ex:1", "scope" => "t1"}]
        })

      assert {:error, %{code: :cannot_supersede_completed_task}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 1,
                 "operations" => [
                   %{"op" => "revise_plan", "reason" => "Try rewrite", "supersede_task_ids" => [t1.logical_key]}
                 ]
               })

      # 4. Unauthorized publish authorization attempt rejected; normal publish starts awaiting_approval
      assert {:error, %{code: :cannot_authorize_publish_via_amendment}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 1,
                 "tasks" => [
                   %{
                     "id" => "pub_hack",
                     "kind" => "publish",
                     "objective" => "Publish PR",
                     "deliverable" => "PR URL",
                     "authorize_publish" => true
                   }
                 ]
               })

      # 5. Amendment expanding write scope gates new edit task behind scope_expansion pending_decision
      {:ok, rev2} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 1,
          "proposal_type" => "amendment",
          "tasks" => [
            %{
              "id" => "new_edit",
              "kind" => "edit",
              "objective" => "Modify pricing logic",
              "deliverable" => "Updated pricing.ex",
              "write_paths" => ["lib/pricing.ex"]
            }
          ]
        })

      [edit_task] = rev2.tasks
      assert edit_task.status == "awaiting_approval"
      assert [%PendingDecision{decision_kind: "scope_expansion", status: "pending"}] = rev2.pending_decisions

      # 6. Read-only PR review forbids edit/publish outright
      %{run: ro_run} = seed_run!(%{mode: "pr_review", read_only_mode: true})

      assert {:error, %{code: :read_only_mode_forbids_write_or_publish}} =
               RevisionEngine.apply_proposal(ro_run.id, %{
                 "based_on_revision" => 0,
                 "tasks" => [
                   %{
                     "id" => "ro_edit",
                     "kind" => "edit",
                     "objective" => "Forbidden write",
                     "deliverable" => "None",
                     "write_paths" => ["lib/a.ex"]
                   }
                 ]
               })
    end

    test "superseding live attempt keeps unrelated task undisturbed and ignores late result" do
      %{run: run} = seed_run!()

      {:ok, _} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{"id" => "keep_running", "kind" => "investigate", "objective" => "Unrelated check", "deliverable" => "D1", "priority" => 10},
            %{"id" => "to_supersede", "kind" => "investigate", "objective" => "Old direction", "deliverable" => "D2", "priority" => 20}
          ]
        })

      {:ok, c_keep} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      {:ok, c_sup} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      {:ok, rev2} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 1,
          "operations" => [
            %{
              "op" => "revise_plan",
              "reason" => "Replace old direction",
              "supersede_task_ids" => ["to_supersede"],
              "replacement_tasks" => [
                %{"id" => "replacement_t", "kind" => "investigate", "objective" => "New focused direction", "deliverable" => "D3"}
              ]
            }
          ]
        })

      assert c_sup.attempt.id in rev2.cancelled_attempt_ids
      # Unrelated running task remains completely undisturbed
      assert Repo.get!(OrchTask, c_keep.task.id).status == "claimed"
      assert Repo.get!(TaskAttempt, c_keep.attempt.id).outcome_status == "in_progress"
      # Original Opus allowance preserved
      assert Repo.get!(Run, run.id).opus_turn_allowance == 1

      # Late completion from superseded attempt -> recorded as late_ignored with 0 evidence mutation
      assert {:ok, :late_ignored, late_att} =
               RevisionEngine.record_task_completion(c_sup.task.id, c_sup.attempt.id, %{
                 "result_status" => "confirmed",
                 "deliverable_summary" => "Stale late answer",
                 "citations" => [%{"source_ref" => "lib/old.ex:5"}]
               })

      assert late_att.outcome_status == "late_ignored"
      assert Repo.all(from e in EvidenceItem, where: e.task_id == ^c_sup.task.id) == []

      events = Repo.all(from e in RunEvent, where: e.run_id == ^run.id, select: e.event_type)
      assert "late_result_ignored" in events
    end
  end

  describe "LoopGuard & FreshReviewer anti-runaway controls (M5)" do
    test "rejects duplicate-only query, depth > 3, and stalls after 2 zero-new-evidence attempts" do
      %{run: run} = seed_run!()

      {:ok, _} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{"id" => "orig_q", "kind" => "investigate", "objective" => "Inspect ALB listeners", "deliverable" => "Report"}
          ]
        })

      # Identical-input duplicate-only amendment rejected
      assert {:error, %{code: :duplicate_task_rejected}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 1,
                 "tasks" => [
                   %{"id" => "dup_q", "kind" => "investigate", "objective" => "inspect alb listeners", "deliverable" => "Report"}
                 ]
               })

      # Subplan depth > 3 rejected
      assert {:error, %{code: :max_subplan_depth_exceeded}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 1,
                 "tasks" => [
                   %{
                     "id" => "too_deep",
                     "kind" => "investigate",
                     "objective" => "Depth 4 child",
                     "deliverable" => "D",
                     "subplan_depth" => 4
                   }
                 ]
               })

      # Zero-new-evidence stall detection (no_new_evidence_streak >= 2)
      {:ok, c1} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      {:ok, rec1} =
        RevisionEngine.record_task_completion(c1.task.id, c1.attempt.id, %{
          "result_status" => "unknown",
          "deliverable_summary" => "No telemetry found",
          "citations" => []
        })

      assert rec1.task.no_new_evidence_streak == 1
      assert rec1.stall_info == nil

      # Re-open for second attempt returning zero new evidence -> stalls and blocks task!
      Repo.query!("UPDATE tasks SET status = 'ready' WHERE id = ?1", [rec1.task.id])
      {:ok, c2} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      {:ok, rec2} =
        RevisionEngine.record_task_completion(c2.task.id, c2.attempt.id, %{
          "result_status" => "unknown",
          "deliverable_summary" => "Still no telemetry",
          "citations" => []
        })

      assert rec2.task.status == "blocked"
      assert rec2.task.no_new_evidence_streak == 2
      assert rec2.stall_info.reason == :no_new_evidence_streak
      assert length(rec2.stall_info.next_steps) >= 2
      assert is_binary(Repo.get!(Run, run.id).blocker_summary)

      assert {:stalled, _} = LoopGuard.check_task_runaway(rec2.task)
    end

    test "FreshReviewer spawns independent session without transcripts and requires measurements/sources to resolve dispute" do
      %{run: run} = seed_run!()

      {:ok, rev1} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{"id" => "claim_t", "kind" => "investigate", "objective" => "Check cache hit ratio", "deliverable" => "Claim"}
          ]
        })

      [task] = rev1.tasks
      {:ok, claimed} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      # Rejects raw worker transcripts unconditionally
      assert {:error, {:prohibited_transcript_input, ["raw_transcript"]}} =
               FreshReviewer.review(%{
                 claim: "Cache hit ratio improved",
                 raw_transcript: "full worker chat log"
               })

      scenario = %{
        responses: [
          %{
            "verdict" => "disputed",
            "summary" => "Claim lacks p99 latency and miss-rate measurements under load",
            "source_ref" => "review:cache_benchmark",
            "required_measurements" => ["p99_latency_ms", "cache_miss_rate"],
            "required_sources" => ["benchmark_report.json"]
          }
        ]
      }

      {:ok, verdict} =
        FreshReviewer.review(
          %{
            run_id: run.id,
            task_id: task.id,
            attempt_id: claimed.attempt.id,
            author_session_id: "author_sess_123",
            claim: "Cache hit ratio improved by 40%",
            evidence_items: [%{summary: "Code change adds ETS lookup", source_ref: "lib/cache.ex:12", certainty: "confirmed"}],
            measurements: []
          },
          adapter: FakePeer,
          scenario: scenario,
          persist: true
        )

      assert verdict.independent_session == true
      assert verdict.reviewer_session_id != "author_sess_123"
      assert verdict.certainty == "disputed"
      assert verdict.finding_status == "disputed"
      assert verdict.requires_new_evidence_to_resolve == true
      assert Repo.get!(OrchTask, task.id).finding_status == "disputed"
      assert verdict.evidence_item.evidence_kind == "reviewer_verdict"

      # Opinion alone cannot resolve a dispute; new measurements/sources can
      assert {:error, :requires_measurements_or_sources} =
               FreshReviewer.can_resolve_dispute?(%{opinion: "I still think it is faster"})

      assert {:ok, :resolvable} =
               FreshReviewer.can_resolve_dispute?(%{
                 measurements: [%{metric: "p99_latency_ms", baseline: 42, candidate: 19}]
               })
    end

    test "request_test_access evaluates Sandbox.Policy and creates blocked_no_override for production requests" do
      %{run: run} = seed_run!()

      {:ok, rev1} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{"id" => "t_access", "kind" => "investigate", "objective" => "Check config", "deliverable" => "Report"}
          ]
        })

      [task] = rev1.tasks

      caps = %CapabilityReport{
        runner: Beam.Sandbox.Runners.FakeRunner,
        available?: true,
        status: :fake_runner,
        environment_digest: @env_digest
      }

      {:ok, rev2} =
        RevisionEngine.apply_proposal(
          run.id,
          %{
            "based_on_revision" => 1,
            "operations" => [
              %{
                "op" => "request_test_access",
                "task_id" => task.logical_key,
                "check_name" => "unit_tests",
                "operation" => "read_file",
                "resource" => %{
                  "connector" => "azure_devops",
                  "environment" => "production",
                  "commit_sha" => @base_sha,
                  "path" => "prod/secrets.env"
                },
                "purpose" => "Try reading prod config"
              }
            ]
          },
          runner_capabilities: caps
        )

      assert [%PendingDecision{policy_outcome: "blocked", status: "blocked_no_override"}] =
               rev2.pending_decisions

      assert Repo.get!(OrchTask, task.id).status == "blocked"
    end
  end
end
