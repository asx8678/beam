defmodule Beam.Verification.Runner.Preparation do
  @moduledoc false
  alias Beam.Verification.Runner.CheckPlans
  alias Beam.Verification.Runner.Digests
  alias Beam.Verification.Runner.Evidence
  alias Beam.Verification.Runner.Persistence
  alias Beam.Verification.Runner.SandboxExecution
  alias Beam.Verification.Runner.Slots
  alias Beam.Approvals
  alias Beam.Sandbox.Policy
  alias Beam.Sandbox.Policy.PolicyDecision
  alias Beam.Sandbox.Runner.RunResult
  alias Beam.Sandbox.Runner.RunSpec
  alias Beam.Schemas.Validations

  def run_candidate_checks_with_slot(
        repo,
        run,
        project,
        anchor_task,
        anchor_attempt,
        candidate_sha,
        mirror_path,
        check_plans,
        now_utc,
        opts,
        broadcast?
      ) do
    slot_held? = Keyword.get(opts, :sandbox_slot_held, false)
    slot_token = "verify_#{Validations.uuid7()}"

    acquire_res =
      if slot_held? do
        :ok
      else
        Slots.acquire_sandbox_slot(
          repo,
          run.id,
          anchor_task.id,
          anchor_attempt.id,
          slot_token,
          now_utc
        )
      end

    case acquire_res do
      :ok ->
        try do
          execute_candidate_check_plans(
            repo,
            run,
            project,
            anchor_task,
            anchor_attempt,
            candidate_sha,
            mirror_path,
            check_plans,
            now_utc,
            opts,
            broadcast?
          )
        after
          if not slot_held? do
            Slots.release_sandbox_slot_by_token(repo, slot_token)
          end
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp execute_candidate_check_plans(
         repo,
         run,
         project,
         anchor_task,
         anchor_attempt,
         candidate_sha,
         mirror_path,
         check_plans,
         now_utc,
         opts,
         broadcast?
       ) do
    Enum.reduce_while(check_plans, {:ok, []}, fn plan, {:ok, acc} ->
      check_def = plan.check_def
      input_refs = plan.input_refs
      is_reproducer? = plan.is_reproducer?
      frozen_digest = if is_reproducer?, do: run.frozen_reproducer_digest, else: nil

      with {:ok, fixtures} <-
             CheckPlans.extract_and_verify_fixtures(input_refs),
           :ok <-
             (if is_reproducer? and is_binary(run.frozen_reproducer_digest) do
                Digests.maybe_verify_frozen_reproducer(
                  repo,
                  run,
                  project,
                  check_def,
                  candidate_sha,
                  mirror_path,
                  fixtures,
                  opts
                )
              else
                :ok
              end),
           {:ok, policy_decision, run_result} <-
             execute_sandbox_check(
               repo,
               run,
               project,
               anchor_task,
               anchor_attempt,
               check_def,
               candidate_sha,
               mirror_path,
               input_refs,
               fixtures,
               frozen_digest,
               opts
             ),
           {:ok, persisted} <-
             Evidence.persist_candidate_check_evidence(
               repo,
               run,
               project,
               plan.evidence_task || anchor_task,
               anchor_attempt,
               check_def,
               candidate_sha,
               frozen_digest,
               is_reproducer?,
               policy_decision,
               run_result,
               now_utc,
               opts,
               broadcast?
             ) do
        {:cont, {:ok, [persisted | acc]}}
      else
        {:approval_needed, decision} ->
          {:halt, {:approval_needed, decision}}

        {:error, reason} ->
          {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, reversed_results} ->
        results = Enum.reverse(reversed_results)
        all_passed? = results != [] and Enum.all?(results, & &1.passed?)
        evidence_ids = Enum.map(results, & &1.evidence_item.id)

        {:ok,
         %{
           passed?: all_passed?,
           candidate_commit_sha: candidate_sha,
           evidence_ids: evidence_ids,
           results: results
         }}

      other ->
        other
    end
  end

  # ---------------------------------------------------------------------------
  # Sandbox Policy Evaluation & Execution
  # ---------------------------------------------------------------------------

  def execute_sandbox_check(
        repo,
        run,
        project,
        task,
        attempt,
        check_def,
        commit_sha,
        mirror_path,
        input_refs,
        fixtures,
        frozen_reproducer_digest,
        opts
      ) do
    check_name = Persistence.fetch_str(check_def, :name)
    inputs_digest = Policy.compute_inputs_digest(input_refs)
    runner_opts = Keyword.get(opts, :runner_opts, [])

    runner_opts =
      if Keyword.has_key?(opts, :runner) do
        Keyword.put(runner_opts, :runner, Keyword.get(opts, :runner))
      else
        runner_opts
      end

    external_resource =
      Keyword.get(opts, :external_resource) ||
        if(fixtures == [],
          do: Persistence.fetch_any(check_def, :external_resource),
          else: nil
        )

    policy_req =
      %{
        run_id: run.id,
        task_id: task && task.id,
        attempt_id: attempt && attempt.id,
        check_name: check_name,
        base_commit_sha: run.base_commit_sha,
        candidate_commit_sha: commit_sha,
        commit_sha: commit_sha,
        inputs_digest: inputs_digest,
        pinned_inputs: fixtures,
        frozen_reproducer_digest: frozen_reproducer_digest,
        policy_version: project.policy_version
      }
      |> then(fn req ->
        if is_map(external_resource) and map_size(external_resource) > 0 do
          Map.put(req, :external_resource, external_resource)
        else
          req
        end
      end)

    policy_ctx = %{
      project: project,
      run_id: run.id,
      task_id: task && task.id,
      attempt_id: attempt && attempt.id,
      base_commit_sha: run.base_commit_sha,
      candidate_commit_sha: commit_sha,
      environment_digest: run.environment_digest,
      policy_version: project.policy_version,
      runner_capabilities: Keyword.get(opts, :runner_capabilities),
      runner_opts: runner_opts,
      connector_opts: Keyword.get(opts, :connector_opts, [])
    }

    case Policy.evaluate(policy_req, policy_ctx) do
      {:blocked, %PolicyDecision{} = pd} ->
        if Keyword.get(opts, :record_blocked, true) do
          _ =
            Approvals.create_blocked_record(
              %{
                run_id: run.id,
                task_id: task && task.id,
                attempt_id: attempt && attempt.id,
                decision_kind: "test_access_fetch",
                check_name: check_name,
                policy_decision: pd
              },
              repo: repo,
              broadcast: Keyword.get(opts, :broadcast, true)
            )
        end

        {:error, {:policy_blocked, pd}}

      {:approval_needed, %PolicyDecision{} = pd} ->
        case Approvals.create_request(
               %{
                 run_id: run.id,
                 task_id: task && task.id,
                 attempt_id: attempt && attempt.id,
                 decision_kind: "test_access_fetch",
                 check_name: check_name,
                 resource: pd.resource_canonical,
                 agent_rationale: pd.agent_rationale
               },
               repo: repo,
               runner_capabilities: Keyword.get(opts, :runner_capabilities),
               runner_opts: runner_opts,
               connector_opts: Keyword.get(opts, :connector_opts, []),
               broadcast: Keyword.get(opts, :broadcast, true)
             ) do
          {:ok, decision} -> {:approval_needed, decision}
          {:blocked, decision} -> {:error, {:policy_blocked, decision}}
          {:error, reason} -> {:error, reason}
        end

      {:automatic, %PolicyDecision{} = pd} ->
        CheckPlans.with_readonly_source(
          mirror_path,
          commit_sha,
          opts,
          fn source_path ->
            spec =
              build_run_spec(
                pd,
                run,
                task,
                attempt,
                commit_sha,
                source_path,
                fixtures,
                frozen_reproducer_digest
              )

            case SandboxExecution.invoke_sandbox_manager(
                   spec,
                   pd,
                   runner_opts,
                   opts
                 ) do
              {:ok, %RunResult{} = run_result} ->
                {:ok, pd, run_result}

              {:blocked, %PolicyDecision{} = blocked_pd} ->
                {:error, {:policy_blocked, blocked_pd}}

              {:approval_needed, %PolicyDecision{} = approval_pd} ->
                {:approval_needed, approval_pd}

              {:error, reason} ->
                {:error, reason}
            end
          end
        )
    end
  end

  defp build_run_spec(
         pd,
         run,
         task,
         attempt,
         commit_sha,
         source_path,
         fixtures,
         frozen_reproducer_digest
       ) do
    spec_map = pd.sandbox_spec || %{}

    %RunSpec{
      execution_id: "ver_#{Validations.uuid7()}",
      run_id: run.id,
      task_id: task && task.id,
      attempt_id: attempt && attempt.id,
      check_name: pd.check_name,
      command: Map.get(spec_map, :command),
      profile: pd.profile,
      commit_sha: commit_sha,
      source_path: source_path || get_in(spec_map, [:read_only_mounts, :source_path]),
      deps_path: get_in(spec_map, [:read_only_mounts, :deps_path]),
      fixtures: fixtures,
      working_dir: "/work/source",
      env: Map.get(spec_map, :env, []),
      limits: Map.get(spec_map, :limits, Policy.default_limits()),
      network: :none,
      inputs_digest: pd.inputs_digest,
      check_digest: pd.check_digest,
      environment_digest: pd.environment_digest || run.environment_digest,
      policy_version: pd.policy_version,
      metadata: %{
        binding_digest: pd.binding_digest,
        frozen_reproducer_digest: frozen_reproducer_digest
      }
    }
  end
end
