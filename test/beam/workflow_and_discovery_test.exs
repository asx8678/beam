defmodule Beam.WorkflowAndDiscoveryTest do
  use Beam.DataCase, async: false

  alias Beam.{Budget, Repo, Scheduler}
  alias Beam.ACP.FakePeer
  alias Beam.Sandbox.Runner.CapabilityReport

  alias Beam.Schemas.{
    BudgetReservation,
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
            %{
              "id" => "code",
              "kind" => "investigate",
              "objective" => "Inspect code",
              "deliverable" => "Findings"
            },
            %{
              "id" => "memory",
              "kind" => "investigate",
              "objective" => "Inspect memory",
              "deliverable" => "Findings"
            },
            %{
              "id" => "deployment",
              "kind" => "investigate",
              "objective" => "Inspect deploy",
              "deliverable" => "Findings"
            }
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
              %{
                "id" => "code",
                "kind" => "investigate",
                "objective" => "Check code paths",
                "deliverable" => "Report",
                "priority" => 10
              },
              %{
                "id" => "memory",
                "kind" => "investigate",
                "objective" => "Check memory usage",
                "deliverable" => "Report",
                "priority" => 20
              },
              %{
                "id" => "deployment",
                "kind" => "investigate",
                "objective" => "Check deployment config",
                "deliverable" => "Report",
                "priority" => 30
              }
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
              %{
                "id" => "consumer_1",
                "kind" => "investigate",
                "objective" => "Verify consumer svc-1 contract",
                "deliverable" => "Report"
              },
              %{
                "id" => "consumer_2",
                "kind" => "investigate",
                "objective" => "Verify consumer svc-2 contract",
                "deliverable" => "Report"
              }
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
              %{
                "id" => "t1",
                "kind" => "investigate",
                "objective" => "First check",
                "deliverable" => "D1"
              },
              %{
                "id" => "t2",
                "kind" => "investigate",
                "objective" => "Second check",
                "deliverable" => "D2",
                "depends_on" => ["t1"]
              }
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
                   %{
                     "id" => "stale_t",
                     "kind" => "investigate",
                     "objective" => "Stale",
                     "deliverable" => "D"
                   }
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
                   %{
                     "op" => "revise_plan",
                     "reason" => "Try rewrite",
                     "supersede_task_ids" => [t1.logical_key]
                   }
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

      assert [%PendingDecision{decision_kind: "scope_expansion", status: "pending"}] =
               rev2.pending_decisions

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
            %{
              "id" => "keep_running",
              "kind" => "investigate",
              "objective" => "Unrelated check",
              "deliverable" => "D1",
              "priority" => 10
            },
            %{
              "id" => "to_supersede",
              "kind" => "investigate",
              "objective" => "Old direction",
              "deliverable" => "D2",
              "priority" => 20
            }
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
                %{
                  "id" => "replacement_t",
                  "kind" => "investigate",
                  "objective" => "New focused direction",
                  "deliverable" => "D3"
                }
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
            %{
              "id" => "orig_q",
              "kind" => "investigate",
              "objective" => "Inspect ALB listeners",
              "deliverable" => "Report"
            }
          ]
        })

      # Identical-input duplicate-only amendment rejected
      assert {:error, %{code: :duplicate_task_rejected}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 1,
                 "tasks" => [
                   %{
                     "id" => "dup_q",
                     "kind" => "investigate",
                     "objective" => "inspect alb listeners",
                     "deliverable" => "Report"
                   }
                 ]
               })

      # Subplan depth > 3 rejected EVEN when planner supplies "subplan_depth": 0!
      {:ok, depth_rev} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 1,
          "tasks" => [
            %{
              "id" => "d1",
              "kind" => "investigate",
              "objective" => "Depth 1",
              "deliverable" => "D",
              "parent_task_id" => "orig_q",
              "subplan_depth" => 0
            },
            %{
              "id" => "d2",
              "kind" => "investigate",
              "objective" => "Depth 2",
              "deliverable" => "D",
              "parent_task_id" => "d1",
              "subplan_depth" => 0
            },
            %{
              "id" => "d3",
              "kind" => "investigate",
              "objective" => "Depth 3",
              "deliverable" => "D",
              "parent_task_id" => "d2",
              "subplan_depth" => 0
            }
          ]
        })

      [d1, d2, d3] = depth_rev.tasks

      # Server-derived depths ignored planner-supplied 0, AND sibling parent_task_id resolved to real UUIDs!
      assert d1.subplan_depth == 1
      assert d2.subplan_depth == 2
      assert d2.parent_task_id == d1.id
      assert d3.subplan_depth == 3
      assert d3.parent_task_id == d2.id

      assert {:error, %{code: :max_subplan_depth_exceeded}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 2,
                 "tasks" => [
                   %{
                     "id" => "too_deep",
                     "kind" => "investigate",
                     "objective" => "Depth 4 child spoofing depth 0",
                     "deliverable" => "D",
                     "parent_task_id" => "d3",
                     "subplan_depth" => 0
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
            %{
              "id" => "claim_t",
              "kind" => "investigate",
              "objective" => "Check cache hit ratio",
              "deliverable" => "Claim"
            }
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
            evidence_items: [
              %{
                summary: "Code change adds ETS lookup",
                source_ref: "lib/cache.ex:12",
                certainty: "confirmed"
              }
            ],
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
            %{
              "id" => "t_access",
              "kind" => "investigate",
              "objective" => "Check config",
              "deliverable" => "Report"
            }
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

  describe "Workflow security & correctness regressions (P0-2, P1-3, P2-1/2/3/6, P3-3)" do
    test "rejects unbudgeted opus_planner/opus_reviewer on investigate and enforces SQLite Budget lifecycle in FreshReviewer" do
      %{run: run} = seed_run!(%{risk_category: "routine", opus_turn_allowance: 0})

      assert {:error, %{code: :invalid_worker_profile_for_kind}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 0,
                 "tasks" => [
                   %{
                     "id" => "opus_sneak",
                     "kind" => "investigate",
                     "worker_profile" => "opus_planner",
                     "objective" => "Try unbudgeted Opus",
                     "deliverable" => "D"
                   }
                 ]
               })

      assert {:error, %{code: :invalid_worker_profile_for_kind}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 0,
                 "tasks" => [
                   %{
                     "id" => "opus_rev_sneak",
                     "kind" => "investigate",
                     "worker_profile" => "opus_reviewer",
                     "objective" => "Try unbudgeted Opus reviewer",
                     "deliverable" => "D"
                   }
                 ]
               })

      # FreshReviewer rejects fake/non-existent budget_reservation_id for opus_reviewer
      assert {:error, :opus_reservation_not_found} =
               FreshReviewer.review(
                 %{
                   run_id: run.id,
                   claim: "Check claim",
                   reviewer_profile: "opus_reviewer",
                   budget_reservation_id: Validations.uuid7()
                 },
                 adapter: FakePeer
               )

      # With a real Critical run & SQLite Budget reservation, FreshReviewer transitions reserved -> dispatched -> spent
      %{run: crit_run} = seed_run!(%{risk_category: "critical", opus_turn_allowance: 2})
      {:ok, res} = Budget.reserve_opus_turn(crit_run.id, "fresh-rev-opus-1", :final_review)

      {:ok, verdict} =
        FreshReviewer.review(
          %{
            run_id: crit_run.id,
            claim: "Critical patch verified",
            reviewer_profile: "opus_reviewer",
            budget_reservation_id: res.id,
            evidence_items: [
              %{source_ref: "test/a.exs:1", summary: "Pass", certainty: "confirmed"}
            ]
          },
          adapter: FakePeer,
          scenario: %{responses: [%{"verdict" => "confirmed", "summary" => "Verified cleanly"}]}
        )

      assert verdict.certainty == "confirmed"
      assert Repo.get!(BudgetReservation, res.id).status == "spent"
      assert Repo.get!(Run, crit_run.id).opus_turns_spent == 1
    end

    test "rejects proposal_type 'initial' at rev > 0, rejects test_access on completed task, and materializes request_verification" do
      %{run: run} = seed_run!()

      {:ok, rev1} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 0,
          "tasks" => [
            %{
              "id" => "inv_a",
              "kind" => "investigate",
              "objective" => "Initial check",
              "deliverable" => "D"
            }
          ]
        })

      [inv_a] = rev1.tasks

      # Attempting to smuggle proposal_type: "initial" at rev > 0 is rejected
      assert {:error, %{code: :invalid_proposal_type}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 1,
                 "proposal_type" => "initial",
                 "tasks" => [
                   %{
                     "id" => "sneaky_edit",
                     "kind" => "edit",
                     "objective" => "Bypass scope expansion",
                     "deliverable" => "D",
                     "write_paths" => ["."]
                   }
                 ]
               })

      # Complete inv_a, then request_test_access targeting completed inv_a must be rejected!
      {:ok, claimed} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      {:ok, _} =
        RevisionEngine.record_task_completion(claimed.task.id, claimed.attempt.id, %{
          "result_status" => "confirmed",
          "deliverable_summary" => "Confirmed",
          "citations" => [%{"source_ref" => "lib/a.ex:1"}]
        })

      caps = %CapabilityReport{
        runner: Beam.Sandbox.Runners.FakeRunner,
        available?: true,
        status: :fake_runner,
        environment_digest: @env_digest
      }

      assert {:error, %{code: :cannot_modify_terminal_task}} =
               RevisionEngine.apply_proposal(
                 run.id,
                 %{
                   "based_on_revision" => 1,
                   "operations" => [
                     %{
                       "op" => "request_test_access",
                       "task_id" => inv_a.logical_key,
                       "check_name" => "unit_tests",
                       "operation" => "read_file",
                       "resource" => %{"connector" => "azure_devops", "path" => "fixtures/a.json"},
                       "purpose" => "Try mutating completed task"
                     }
                   ]
                 },
                 runner_capabilities: caps
               )

      # request_verification materializes a real verify task in RevisionEngine
      {:ok, rev2} =
        RevisionEngine.apply_proposal(
          run.id,
          %{
            "based_on_revision" => 1,
            "operations" => [
              %{
                "op" => "request_verification",
                "check_name" => "unit_tests",
                "task_id" => inv_a.logical_key
              }
            ]
          },
          runner_capabilities: caps
        )

      assert [%{kind: "verify", check_name: "unit_tests", status: "ready"}] = rev2.tasks
    end

    test "publish task creates git_publish_pr decision, duplicate test_access dedups, downstream supersede/in-flight add_dep rejected, stalled parent blocked, dispute guard & secret redaction enforced" do
      %{run: run} = seed_run!()

      # 1. Secret inside raw JSON proposal is redacted before persisting proposal_json
      secret_token = "ghp_1234567890abcdef1234567890abcdef1234"

      {:ok, rev1} =
        RevisionEngine.apply_proposal(
          run.id,
          Jason.encode!(%{
            "based_on_revision" => 0,
            "reason" => "Check auth with #{secret_token}",
            "tasks" => [
              %{
                "id" => "upstream_t",
                "kind" => "investigate",
                "objective" => "Upstream",
                "deliverable" => "D1"
              },
              %{
                "id" => "downstream_t",
                "kind" => "investigate",
                "objective" => "Downstream",
                "deliverable" => "D2",
                "depends_on" => ["upstream_t"]
              },
              %{
                "id" => "pub_t",
                "kind" => "publish",
                "objective" => "Publish PR",
                "deliverable" => "Draft PR"
              }
            ]
          })
        )

      refute rev1.plan_revision.proposal_json =~ secret_token
      assert rev1.plan_revision.proposal_json =~ "[REDACTED]"

      # 2. Admitting publish task created a git_publish_pr PendingDecision
      assert [%PendingDecision{decision_kind: "git_publish_pr", status: "pending"}] =
               rev1.pending_decisions

      # 3. Superseding upstream_t while active downstream_t depends on it is rejected
      assert {:error, %{code: :superseded_task_has_active_dependents}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 1,
                 "operations" => [
                   %{
                     "op" => "revise_plan",
                     "reason" => "Supersede upstream only",
                     "supersede_task_ids" => ["upstream_t"]
                   }
                 ]
               })

      # 4. Claim upstream_t -> add_dependency on claimed/in-flight task is rejected
      {:ok, claimed_up} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)
      assert claimed_up.task.logical_key == "upstream_t"

      assert {:error, %{code: :cannot_modify_in_flight_task}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 1,
                 "operations" => [
                   %{
                     "op" => "add_dependency",
                     "task_id" => "upstream_t",
                     "depends_on_task_id" => "pub_t"
                   }
                 ]
               })

      # 5. Superseding both upstream_t and downstream_t succeeds AND releases upstream_t's unsettled credit estimate hold!
      before_outstanding = Repo.get!(Run, run.id).credits_estimated_outstanding_micros
      assert before_outstanding == 10_000

      {:ok, rev2} =
        RevisionEngine.apply_proposal(run.id, %{
          "based_on_revision" => 1,
          "operations" => [
            %{
              "op" => "revise_plan",
              "reason" => "Replace both tasks",
              "supersede_task_ids" => ["upstream_t", "downstream_t"],
              "replacement_tasks" => [
                %{
                  "id" => "fresh_t",
                  "kind" => "investigate",
                  "objective" => "Fresh task",
                  "deliverable" => "D3"
                }
              ]
            }
          ]
        })

      assert Repo.get!(Run, run.id).credits_estimated_outstanding_micros == 0
      [fresh_t] = rev2.tasks

      # 6. Duplicate request_test_access ops deduplicate cleanly without UNIQUE constraint crash
      Repo.query!(
        "UPDATE projects SET permitted_connectors_json = ?1 WHERE id = ?2",
        [
          Jason.encode!([
            %{
              "connector" => "azure_devops",
              "enabled" => true,
              "scope" => "read_only",
              "organization" => "Demo",
              "project" => "Shop",
              "repositories" => ["fixtures"]
            }
          ]),
          run.project_id
        ]
      )

      caps = %CapabilityReport{
        runner: Beam.Sandbox.Runners.FakeRunner,
        available?: true,
        status: :fake_runner,
        environment_digest: @env_digest
      }

      req_op = %{
        "op" => "request_test_access",
        "task_id" => fresh_t.logical_key,
        "check_name" => "unit_tests",
        "operation" => "read_file",
        "resource" => %{
          "connector" => "azure_devops",
          "organization" => "Demo",
          "project" => "Shop",
          "repository" => "fixtures",
          "commit_sha" => @base_sha,
          "path" => "fixtures/case.json"
        },
        "purpose" => "Need fixture"
      }

      {:ok, _rev3} =
        RevisionEngine.apply_proposal(
          run.id,
          %{"based_on_revision" => 2, "operations" => [req_op, req_op]},
          runner_capabilities: caps
        )

      pending_access_decs =
        Repo.all(
          from d in PendingDecision,
            where:
              d.task_id == ^fresh_t.id and d.decision_kind == "test_access_fetch" and
                d.status == "pending"
        )

      assert length(pending_access_decs) == 1

      # 7. Stalled parent cannot spawn child tasks (LoopGuard.check_task_runaway)
      Repo.query!("UPDATE tasks SET status = 'ready', no_new_evidence_streak = 2 WHERE id = ?1", [
        fresh_t.id
      ])

      assert {:error, %{code: :parent_task_stalled}} =
               RevisionEngine.apply_proposal(run.id, %{
                 "based_on_revision" => 3,
                 "tasks" => [
                   %{
                     "id" => "child_of_stalled",
                     "kind" => "investigate",
                     "objective" => "Child",
                     "deliverable" => "D",
                     "parent_task_id" => fresh_t.logical_key
                   }
                 ]
               })

      # 8. Disputed finding cannot be cleared back to accepted_confirmed by opinion-only completion
      Repo.query!(
        "UPDATE tasks SET status = 'ready', no_new_evidence_streak = 0, finding_status = 'disputed' WHERE id = ?1",
        [fresh_t.id]
      )

      Repo.query!("UPDATE pending_decisions SET status = 'invalidated' WHERE task_id = ?1", [
        fresh_t.id
      ])

      {:ok, c_disp} = Scheduler.claim_next_task(run.id, admission_limit: 2, broadcast: false)

      {:ok, rec_opinion} =
        RevisionEngine.record_task_completion(c_disp.task.id, c_disp.attempt.id, %{
          "result_status" => "confirmed",
          "deliverable_summary" => "I still believe it is right without measurements",
          "citations" => []
        })

      assert rec_opinion.task.finding_status == "disputed"
    end
  end
end
