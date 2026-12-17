defmodule Beam.Verification.Runner do
  @moduledoc """
  Deterministic sandboxed verification & frozen reproducer runner
  (`IMPLEMENTATION_PLAN.md` §5.2, §5.3, M6/M7).

  Responsibilities:
  - Evaluates `Beam.Sandbox.Policy.evaluate/2` and executes checks strictly
    through `Beam.Sandbox.Manager.execute/2` (fail-closed on macOS unless
    `FakeRunner` in `:test` or a configured `LinuxWorker`).
  - Computes canonical `composite_binding_digest` and `frozen_reproducer_digest`,
    redacts & bounds raw outputs into `artifact_records`, and persists
    cryptographically bound `evidence_items`.
  - Freezes `runs.frozen_reproducer_digest` on baseline reproducer failure
    (`run_reproducer/3`) and verifies verbatim reproducer integrity before
    running candidate checks (`verify_candidate_commit/3` & `run_verification/3`),
    aborting immediately with `{:error, :reproducer_tampered}` if modified.
  - Re-evaluates evidence applicability (`evidence_applicability/3`) against
    current commit, inputs, check definition, environment, policy version, and
    freshness TTL for `ReviewLive` and `HistoryLive`.
  """

  import Ecto.Query

  alias Beam.{Approvals, Events, Redactor, Repo}
  alias Beam.Git.{CLI, Mirror}
  alias Beam.Sandbox.{Manager, Policy, Runner}
  alias Beam.Sandbox.Policy.PolicyDecision
  alias Beam.Sandbox.Runner.{RunResult, RunSpec}

  alias Beam.Schemas.{
    ArtifactRecord,
    EvidenceItem,
    Project,
    Run,
    Task,
    TaskAttempt,
    Validations
  }

  @max_summary_bytes 16_384
  @default_max_output_bytes 262_144
  @log_retention_days 7
  @report_retention_days 30
  @default_lease_ttl_sec 300

  # ---------------------------------------------------------------------------
  # Public API
  # ---------------------------------------------------------------------------

  @doc """
  Runs a `reproduce` task against `run.base_commit_sha` in a clean offline
  sandbox, verifies the expected failure occurs, freezes
  `runs.frozen_reproducer_digest`, records `evidence_items`
  (`evidence_kind: "reproduction_failure"`) and redacted `artifact_records`,
  and marks the `reproduce` task `completed` with `accepted_confirmed`.
  """
  @spec run_reproducer(String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:approval_needed, term()} | {:error, term()}
  def run_reproducer(task_id, attempt_id, opts \\ [])
      when is_binary(task_id) and is_binary(attempt_id) do
    repo = Keyword.get(opts, :repo, Repo)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      do_run_reproducer(repo, task_id, attempt_id, opts)
    end)
  end

  defp do_run_reproducer(repo, task_id, attempt_id, opts) do
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    with {:ok, task, attempt, run, project} <- load_task_context(repo, task_id, attempt_id),
         :ok <- ensure_attempt_live(task, attempt),
         {:ok, check_def} <- resolve_check_definition(project, task.check_name || Keyword.get(opts, :check_name)) do
      commit_sha = run.base_commit_sha
      mirror_path = Keyword.get(opts, :mirror_path) || project.local_mirror_path
      input_refs = decode_json_list(task.input_refs_json)

      with {:ok, fixtures} <- extract_and_verify_fixtures(input_refs),
           {:ok, repro_meta} <-
             compute_reproducer_snapshot(check_def, commit_sha, mirror_path, fixtures, opts),
           {:ok, policy_decision, run_result} <-
             execute_sandbox_check(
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
               repro_meta.frozen_reproducer_digest,
               opts
             ) do
        finalize_reproducer_result(
          repo,
          task,
          attempt,
          run,
          project,
          check_def,
          repro_meta,
          policy_decision,
          run_result,
          now_utc,
          opts,
          broadcast?
        )
      else
        {:approval_needed, decision} ->
          release_sandbox_slot_for_attempt(repo, attempt.id)
          {:approval_needed, decision}

        {:error, reason} = err ->
          release_sandbox_slot_for_attempt(repo, attempt.id)
          maybe_mark_attempt_failed_on_error(repo, task, attempt, reason, now_utc, broadcast?)
          err
      end
    end
  end

  @doc """
  Runs a `verify` task against the run's candidate commit (or `opts[:candidate_sha]`)
  in a fresh clean offline sandbox with approved read-only fixtures, verifying
  verbatim frozen reproducer integrity when `runs.frozen_reproducer_digest` is
  set, persisting redacted `artifact_records` and `evidence_items`
  (`evidence_kind: "verification_check"`).
  """
  @spec run_verification(String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:approval_needed, term()} | {:error, term()}
  def run_verification(task_id, attempt_id, opts \\ [])
      when is_binary(task_id) and is_binary(attempt_id) do
    repo = Keyword.get(opts, :repo, Repo)

    with_optional_dynamic_repo(repo, Keyword.get(opts, :dynamic_repo), fn ->
      do_run_verification(repo, task_id, attempt_id, opts)
    end)
  end

  defp do_run_verification(repo, task_id, attempt_id, opts) do
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    with {:ok, task, attempt, run, project} <- load_task_context(repo, task_id, attempt_id),
         :ok <- ensure_attempt_live(task, attempt),
         {:ok, check_def} <- resolve_check_definition(project, task.check_name || Keyword.get(opts, :check_name)) do
      candidate_sha = Keyword.get(opts, :candidate_sha) || run.candidate_commit_sha || run.head_commit_sha
      mirror_path = Keyword.get(opts, :mirror_path) || project.local_mirror_path
      input_refs = decode_json_list(task.input_refs_json)

      with {:ok, fixtures} <- extract_and_verify_fixtures(input_refs),
           :ok <-
             maybe_verify_frozen_reproducer(
               repo,
               run,
               project,
               check_def,
               candidate_sha,
               mirror_path,
               fixtures,
               opts
             ),
           {:ok, policy_decision, run_result} <-
             execute_sandbox_check(
               repo,
               run,
               project,
               task,
               attempt,
               check_def,
               candidate_sha,
               mirror_path,
               input_refs,
               fixtures,
               run.frozen_reproducer_digest,
               opts
             ) do
        finalize_verification_result(
          repo,
          task,
          attempt,
          run,
          project,
          check_def,
          candidate_sha,
          policy_decision,
          run_result,
          now_utc,
          opts,
          broadcast?
        )
      else
        {:approval_needed, decision} ->
          release_sandbox_slot_for_attempt(repo, attempt.id)
          {:approval_needed, decision}

        {:error, :reproducer_tampered} = err ->
          release_sandbox_slot_for_attempt(repo, attempt.id)
          record_reproducer_tampered!(repo, run.id, task, attempt, candidate_sha, now_utc, broadcast?)
          err

        {:error, reason} = err ->
          release_sandbox_slot_for_attempt(repo, attempt.id)
          maybe_mark_attempt_failed_on_error(repo, task, attempt, reason, now_utc, broadcast?)
          err
      end
    end
  end

  @doc """
  Verifies `candidate_sha` BEFORE Git CAS ref promotion (`Beam.Git.Integrator`
  Step 5).

  1. If `runs.frozen_reproducer_digest` is set, verifies the frozen reproducer
     file at `candidate_sha` (or `opts[:worktree_path]`) matches the frozen
     digest verbatim — aborting immediately with `{:error, :reproducer_tampered}`
     if tampered.
  2. Executes all required candidate checks (the frozen reproducer plus any
     registered/scheduled verification checks) in clean offline sandboxes under
     `'sandbox_slot'` (preserving strict lock ordering `'git_integration_slot'`
     -> `'sandbox_slot'`).
  3. Persists redacted `artifact_records` and `evidence_items`
     (`evidence_kind: "verification_check"`) bound to exact `candidate_sha`.

  Returns `{:ok, %{passed?: boolean(), evidence_ids: [String.t()], candidate_commit_sha: String.t(), results: [map()]}}`.
  """
  @spec verify_candidate_commit(String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:approval_needed, term()} | {:error, term()}
  def verify_candidate_commit(run_id, candidate_sha, opts \\ [])
      when is_binary(run_id) and is_binary(candidate_sha) do
    repo = Keyword.get(opts, :repo, Repo)
    broadcast? = Keyword.get(opts, :broadcast, true)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    cond do
      not Policy.valid_commit_sha?(candidate_sha) ->
        {:error, {:invalid_commit_sha, candidate_sha}}

      true ->
        case repo.get(Run, run_id) do
          nil ->
            {:error, :run_not_found}

          %Run{} = run ->
            project = repo.get!(Project, run.project_id)
            mirror_path = Keyword.get(opts, :mirror_path) || project.local_mirror_path

            with {:ok, anchor_task, anchor_attempt} <- resolve_verification_anchor(repo, run.id, opts),
                 :ok <- verify_reproducer_integrity(run, project, candidate_sha, Keyword.put(opts, :repo, repo)),
                 {:ok, check_plans} <- resolve_candidate_check_plans(repo, run, project, anchor_task, opts) do
              run_candidate_checks_with_slot(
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
            else
              {:error, :reproducer_tampered} = err ->
                record_reproducer_tampered!(repo, run.id, nil, nil, candidate_sha, now_utc, broadcast?)
                err

              other ->
                other
            end
        end
    end
  end

  @doc """
  Pure/deterministic evidence applicability evaluator for `ReviewLive` and
  `HistoryLive`.

  Re-computes current `(commit_sha, inputs_digest, check_digest,
  frozen_reproducer_digest, environment_digest, policy_version)` and checks
  stored applicability + freshness TTL.

  Returns `:applicable` or `{:invalidated, reason_atom}`.
  """
  @spec evidence_applicability(EvidenceItem.t() | map(), Project.t() | map(), keyword()) ::
          :applicable | {:invalidated, atom()}
  def evidence_applicability(evidence_item, project, opts \\ [])
      when is_map(evidence_item) and is_map(project) do
    run = Keyword.get(opts, :run)
    now_utc = Keyword.get_lazy(opts, :now_utc, &Validations.utc_now_usec/0)

    stored_status = fetch_str(evidence_item, :applicability_status) || "valid"
    ev_kind = fetch_str(evidence_item, :evidence_kind)
    ev_commit = fetch_str(evidence_item, :commit_sha)
    ev_inputs_digest = fetch_str(evidence_item, :inputs_digest)
    ev_check_digest = fetch_str(evidence_item, :check_digest)
    ev_repro_digest = fetch_str(evidence_item, :frozen_reproducer_digest)
    ev_env_digest = fetch_str(evidence_item, :environment_digest)
    ev_policy_version = fetch_int(evidence_item, :policy_version) || 1
    ev_composite = fetch_str(evidence_item, :composite_binding_digest)
    ev_ttl = fetch_int(evidence_item, :freshness_ttl_sec)
    ev_observed_at = fetch_any(evidence_item, :observed_at)

    current_policy_version = fetch_int(project, :policy_version) || 1

    target_commit =
      Keyword.get(opts, :commit_sha) ||
        (run && (run.candidate_commit_sha || run.head_commit_sha))

    target_inputs_digest =
      cond do
        is_binary(Keyword.get(opts, :inputs_digest)) ->
          Keyword.get(opts, :inputs_digest)

        Keyword.has_key?(opts, :inputs) ->
          Policy.compute_inputs_digest(Keyword.get(opts, :inputs))

        true ->
          nil
      end

    target_env_digest = Keyword.get(opts, :environment_digest) || (run && run.environment_digest)
    target_repro_digest = Keyword.get(opts, :frozen_reproducer_digest) || (run && run.frozen_reproducer_digest)

    check_name =
      Keyword.get(opts, :check_name) ||
        extract_check_name_from_evidence(evidence_item)

    current_check_status = check_definition_drift(project, check_name, ev_check_digest)

    cond do
      stored_status != "valid" ->
        {:invalidated, safe_status_atom(stored_status)}

      current_policy_version != ev_policy_version ->
        {:invalidated, :policy_version_changed}

      is_binary(target_commit) and ev_kind != "reproduction_failure" and ev_commit != target_commit ->
        {:invalidated, :invalidated_commit_changed}

      is_binary(target_inputs_digest) and target_inputs_digest != ev_inputs_digest ->
        {:invalidated, :invalidated_inputs_changed}

      current_check_status != :ok ->
        current_check_status

      is_binary(target_repro_digest) and is_binary(ev_repro_digest) and target_repro_digest != ev_repro_digest ->
        {:invalidated, :invalidated_check_changed}

      is_binary(target_env_digest) and target_env_digest != ev_env_digest ->
        {:invalidated, :invalidated_env_changed}

      stale_by_ttl?(ev_observed_at, ev_ttl, now_utc) ->
        {:invalidated, :stale_age}

      true ->
        recomputed =
          Policy.compute_composite_binding_digest(%{
            commit_sha: ev_commit,
            inputs_digest: ev_inputs_digest,
            check_digest: ev_check_digest,
            frozen_reproducer_digest: ev_repro_digest,
            environment_digest: ev_env_digest,
            policy_version: ev_policy_version
          })

        if is_binary(ev_composite) and recomputed != ev_composite do
          {:invalidated, :composite_digest_mismatch}
        else
          :applicable
        end
    end
  end

  @doc """
  Computes the canonical 64-character SHA-256 `frozen_reproducer_digest` over
  the reproducer path, reproducer file bytes digest, check command/definition,
  and sorted fixture digests.
  """
  @spec compute_frozen_reproducer_digest(map()) :: String.t()
  def compute_frozen_reproducer_digest(params) when is_map(params) do
    fixture_digests =
      params
      |> fetch_any(:fixture_digests)
      |> case do
        list when is_list(list) -> list |> Enum.map(&to_string/1) |> Enum.sort()
        _ -> []
      end

    %{
      "check_digest" => fetch_str(params, :check_digest),
      "command" => fetch_any(params, :command),
      "reproducer_path" => fetch_str(params, :reproducer_path),
      "reproducer_content_sha256" => fetch_str(params, :reproducer_content_sha256),
      "fixture_digests" => fixture_digests
    }
    |> Policy.canonical_json()
    |> Validations.sha256_hex()
  end

  @doc """
  Verifies that if `run.frozen_reproducer_digest` is set, the reproducer file at
  `commit_sha` (or `opts[:worktree_path]`) has NOT been modified or deleted.

  Returns `:ok` or `{:error, :reproducer_tampered}`.
  """
  @spec verify_reproducer_integrity(Run.t(), Project.t(), String.t(), keyword()) ::
          :ok | {:error, :reproducer_tampered}
  def verify_reproducer_integrity(%Run{frozen_reproducer_digest: nil}, _project, _commit_sha, _opts),
    do: :ok

  def verify_reproducer_integrity(%Run{frozen_reproducer_digest: expected_digest} = run, project, commit_sha, opts)
      when is_binary(expected_digest) do
    repo = Keyword.get(opts, :repo, Repo)
    mirror_path = Keyword.get(opts, :mirror_path) || project.local_mirror_path

    baseline_meta = load_baseline_reproducer_meta(repo, run.id)
    check_name = Keyword.get(opts, :reproducer_check_name) || baseline_meta[:check_name]

    check_def =
      case resolve_check_definition(project, check_name) do
        {:ok, defn} -> defn
        _ -> %{"name" => check_name, "command" => baseline_meta[:command]}
      end

    repro_path =
      Keyword.get(opts, :reproducer_path) ||
        baseline_meta[:reproducer_path] ||
        infer_reproducer_path(check_def)

    expected_content_sha = baseline_meta[:reproducer_content_sha256]
    fixture_digests = baseline_meta[:fixture_digests] || []

    cond do
      is_nil(repro_path) ->
        # Reproducer had no tracked file path (pure synthetic FakeRunner check)
        :ok

      true ->
        case read_reproducer_bytes(repro_path, commit_sha, mirror_path, opts) do
          {:ok, bytes} ->
            actual_content_sha = Validations.sha256_hex(bytes)

            if is_binary(expected_content_sha) and actual_content_sha != expected_content_sha do
              {:error, :reproducer_tampered}
            else
              check_digest = baseline_meta[:check_digest] || Policy.compute_check_digest(check_def)

              recomputed =
                compute_frozen_reproducer_digest(%{
                  check_digest: check_digest,
                  command: check_def["command"] || check_def[:command],
                  reproducer_path: repro_path,
                  reproducer_content_sha256: actual_content_sha,
                  fixture_digests: fixture_digests
                })

              if recomputed == expected_digest do
                :ok
              else
                {:error, :reproducer_tampered}
              end
            end

          {:error, _} ->
            {:error, :reproducer_tampered}
        end
    end
  end

  # ---------------------------------------------------------------------------
  # Candidate Verification Execution Pipeline
  # ---------------------------------------------------------------------------

  defp run_candidate_checks_with_slot(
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
        acquire_sandbox_slot(repo, run.id, anchor_task.id, anchor_attempt.id, slot_token, now_utc)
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
            release_sandbox_slot_by_token(repo, slot_token)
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

      with {:ok, fixtures} <- extract_and_verify_fixtures(input_refs),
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
             persist_candidate_check_evidence(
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

  defp execute_sandbox_check(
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
    check_name = fetch_str(check_def, :name)
    inputs_digest = Policy.compute_inputs_digest(input_refs)
    runner_opts = Keyword.get(opts, :runner_opts, [])

    runner_opts =
      if Keyword.has_key?(opts, :runner) do
        Keyword.put(runner_opts, :runner, Keyword.get(opts, :runner))
      else
        runner_opts
      end

    policy_req = %{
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
        with_readonly_source(mirror_path, commit_sha, opts, fn source_path ->
          spec = build_run_spec(pd, run, task, attempt, commit_sha, source_path, fixtures, frozen_reproducer_digest)

          case invoke_sandbox_manager(spec, runner_opts, opts) do
            {:ok, %RunResult{} = run_result} ->
              {:ok, pd, run_result}

            {:blocked, %PolicyDecision{} = blocked_pd} ->
              {:error, {:policy_blocked, blocked_pd}}

            {:approval_needed, %PolicyDecision{} = approval_pd} ->
              {:approval_needed, approval_pd}

            {:error, reason} ->
              {:error, reason}
          end
        end)
    end
  end

  defp build_run_spec(pd, run, task, attempt, commit_sha, source_path, fixtures, frozen_reproducer_digest) do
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

  defp invoke_sandbox_manager(%RunSpec{} = spec, runner_opts, opts) do
    manager_opts =
      runner_opts
      |> Keyword.merge(Keyword.take(opts, [:wait, :timeout_ms, :cancel_grace_ms, :call_timeout_ms]))

    case Keyword.get(opts, :sandbox_manager) do
      server when not is_nil(server) ->
        Manager.execute(spec, Keyword.put(manager_opts, :server, server))

      nil ->
        if Process.whereis(Manager) do
          Manager.execute(spec, Keyword.put(manager_opts, :server, Manager))
        else
          # Standalone test fallback: start an ephemeral unnamed Manager using the exact configured adapter
          # (BlockedLocal fail-closed outside :test, FakeRunner in :test) so Manager's single-slot,
          # timeout, redaction, and verify_cleanup guarantees still execute faithfully.
          runner = Keyword.get(runner_opts, :runner) || Runner.adapter(runner_opts)
          {:ok, tmp_mgr} = Manager.start_link(name: nil, runner: runner)

          try do
            Manager.execute(spec, Keyword.put(manager_opts, :server, tmp_mgr))
          after
            if Process.alive?(tmp_mgr) do
              GenServer.stop(tmp_mgr, :normal, 5_000)
            end
          end
        end
    end
  end

  # ---------------------------------------------------------------------------
  # Persistence of Artifacts & Evidence
  # ---------------------------------------------------------------------------

  defp finalize_reproducer_result(
         repo,
         task,
         attempt,
         run,
         project,
         check_def,
         repro_meta,
         policy_decision,
         %RunResult{} = run_result,
         now_utc,
         opts,
         broadcast?
       ) do
    expected_failure? = reproducer_failed_as_expected?(run_result, check_def, opts)
    check_name = fetch_str(check_def, :name)
    env_digest = policy_decision.environment_digest || run_result.environment_digest || run.environment_digest
    frozen_digest = repro_meta.frozen_reproducer_digest

    composite_digest =
      Policy.compute_composite_binding_digest(%{
        commit_sha: run.base_commit_sha,
        inputs_digest: policy_decision.inputs_digest,
        check_digest: policy_decision.check_digest,
        frozen_reproducer_digest: frozen_digest,
        environment_digest: env_digest,
        policy_version: project.policy_version
      })

    combined_output = format_sandbox_output(run_result)
    max_out_bytes = get_in(policy_decision.sandbox_spec || %{}, [:limits, :max_output_bytes]) || @default_max_output_bytes
    artifact_file = write_redacted_artifact_file!(run.id, "reproducer_output", combined_output, max_out_bytes, opts)

    tx_res =
      run_in_immediate_tx(repo, fn ->
        live_task = repo.get!(Task, task.id)
        live_attempt = repo.get!(TaskAttempt, attempt.id)

        if attempt_superseded?(live_task, live_attempt) do
          mark_late_ignored!(repo, live_attempt, run.id, now_utc)
        else
          artifact =
            insert_artifact_record!(
              repo,
              run.id,
              task.id,
              attempt.id,
              "reproducer_output",
              "text/plain",
              artifact_file,
              max_out_bytes,
              @report_retention_days,
              now_utc
            )

          summary_raw =
            if expected_failure? do
              "Frozen reproducer `#{check_name}` failed on baseline #{String.slice(run.base_commit_sha, 0, 7)} as expected (exit #{inspect(run_result.exit_code)}): #{excerpt((run_result.stderr || "") <> "\n" <> (run_result.stdout || ""))}"
            else
              "Reproducer `#{check_name}` did not fail as expected on baseline #{String.slice(run.base_commit_sha, 0, 7)} (status=#{run_result.status}, exit=#{inspect(run_result.exit_code)})."
            end

          summary_redacted = Redactor.redact_and_truncate(summary_raw, @max_summary_bytes).content

          payload =
            Redactor.redact(%{
              "phase" => "baseline_reproducer",
              "check_name" => check_name,
              "command" => check_def["command"] || check_def[:command],
              "reproducer_path" => repro_meta.reproducer_path,
              "reproducer_content_sha256" => repro_meta.reproducer_content_sha256,
              "fixture_digests" => repro_meta.fixture_digests,
              "status" => Atom.to_string(run_result.status),
              "exit_code" => run_result.exit_code,
              "expected_failure_confirmed" => expected_failure?,
              "duration_ms" => run_result.duration_ms,
              "artifact_ids" => [artifact.id]
            })

          evidence =
            insert_evidence_item!(repo, %{
              run_id: run.id,
              task_id: task.id,
              attempt_id: attempt.id,
              evidence_kind: "reproduction_failure",
              certainty: if(expected_failure?, do: "confirmed", else: "unknown"),
              summary_redacted: summary_redacted,
              structured_payload_json: Jason.encode!(payload),
              source_ref: repro_meta.reproducer_path || "check:#{check_name}",
              observed_at: now_utc,
              scope_description: "Offline baseline reproducer check `#{check_name}` on #{run.base_commit_sha}",
              uncertainty_notes:
                if(expected_failure?,
                  do: nil,
                  else: "Reproducer did not produce expected baseline failure (status=#{run_result.status})."
                ),
              commit_sha: run.base_commit_sha,
              inputs_digest: policy_decision.inputs_digest,
              check_digest: policy_decision.check_digest,
              frozen_reproducer_digest: frozen_digest,
              environment_digest: env_digest,
              policy_version: project.policy_version,
              composite_binding_digest: composite_digest,
              assertions_passed: run_result.status == :passed,
              applicability_status: "valid"
            })

          now_iso = Validations.iso8601_usec(now_utc)
          release_sandbox_slot_for_attempt_in_tx!(repo, attempt.id)

          if expected_failure? do
            repo.query!(
              "UPDATE runs SET frozen_reproducer_digest = ?1, updated_at = ?2 WHERE id = ?3",
              [frozen_digest, now_iso, run.id]
            )

            repo.query!(
              """
              UPDATE tasks
              SET status = 'completed',
                  finding_status = 'accepted_confirmed',
                  frozen_reproducer_digest = ?1,
                  active_attempt_id = NULL,
                  updated_at = ?2
              WHERE id = ?3
              """,
              [frozen_digest, now_iso, task.id]
            )

            repo.query!(
              """
              UPDATE task_attempts
              SET process_status = 'exited_ok',
                  outcome_status = 'completed_valid',
                  new_evidence_count = new_evidence_count + 1,
                  finished_at = ?1
              WHERE id = ?2
              """,
              [now_iso, attempt.id]
            )

            event =
              Events.append_event!(
                run.id,
                %{
                  event_type: "reproducer_frozen",
                  entity_type: "run",
                  entity_id: run.id,
                  actor: "verification_runner",
                  occurred_at: now_utc,
                  payload: %{
                    task_id: task.id,
                    attempt_id: attempt.id,
                    check_name: check_name,
                    base_commit_sha: run.base_commit_sha,
                    frozen_reproducer_digest: frozen_digest,
                    evidence_id: evidence.id,
                    artifact_id: artifact.id
                  }
                },
                repo: repo
              )

            {:ok, {:reproduced, evidence, [artifact.id], event}}
          else
            repo.query!(
              """
              UPDATE tasks
              SET status = 'failed',
                  finding_status = 'unverified',
                  active_attempt_id = NULL,
                  updated_at = ?1
              WHERE id = ?2
              """,
              [now_iso, task.id]
            )

            repo.query!(
              """
              UPDATE task_attempts
              SET process_status = ?1,
                  outcome_status = 'failed',
                  error_code = 'reproducer_did_not_fail_as_expected',
                  error_summary = ?2,
                  finished_at = ?3
              WHERE id = ?4
              """,
              [process_status_for_run_result(run_result), summary_redacted, now_iso, attempt.id]
            )

            event =
              Events.append_event!(
                run.id,
                %{
                  event_type: "reproducer_failed_to_reproduce",
                  entity_type: "task",
                  entity_id: task.id,
                  actor: "verification_runner",
                  occurred_at: now_utc,
                  payload: %{
                    task_id: task.id,
                    attempt_id: attempt.id,
                    status: Atom.to_string(run_result.status),
                    exit_code: run_result.exit_code,
                    evidence_id: evidence.id
                  }
                },
                repo: repo
              )

            {:ok, {:not_reproduced, evidence, [artifact.id], event}}
          end
        end
      end)

    case tx_res do
      {:ok, {:late_ignored, event}} ->
        if broadcast?, do: Events.broadcast_after_commit(event)
        {:error, :attempt_superseded}

      {:ok, {:reproduced, evidence, artifact_ids, event}} ->
        if broadcast?, do: Events.broadcast_after_commit(event)

        {:ok,
         %{
           reproduced?: true,
           frozen_reproducer_digest: frozen_digest,
           evidence_item: evidence,
           evidence_ids: [evidence.id],
           artifact_ids: artifact_ids,
           run_result: run_result,
           event: event
         }}

      {:ok, {:not_reproduced, _evidence, _artifact_ids, event}} ->
        if broadcast?, do: Events.broadcast_after_commit(event)
        {:error, :reproducer_did_not_fail_as_expected}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp finalize_verification_result(
         repo,
         task,
         attempt,
         run,
         project,
         check_def,
         candidate_sha,
         policy_decision,
         %RunResult{} = run_result,
         now_utc,
         opts,
         broadcast?
       ) do
    passed? = run_result.status == :passed and (run_result.exit_code in [0, nil])
    check_name = fetch_str(check_def, :name)
    env_digest = policy_decision.environment_digest || run_result.environment_digest || run.environment_digest
    frozen_digest = task.frozen_reproducer_digest || run.frozen_reproducer_digest

    composite_digest =
      Policy.compute_composite_binding_digest(%{
        commit_sha: candidate_sha,
        inputs_digest: policy_decision.inputs_digest,
        check_digest: policy_decision.check_digest,
        frozen_reproducer_digest: frozen_digest,
        environment_digest: env_digest,
        policy_version: project.policy_version
      })

    max_out_bytes = get_in(policy_decision.sandbox_spec || %{}, [:limits, :max_output_bytes]) || @default_max_output_bytes
    stdout_file = write_redacted_artifact_file!(run.id, "sandbox_stdout", run_result.stdout || "", max_out_bytes, opts)
    stderr_file = write_redacted_artifact_file!(run.id, "sandbox_stderr", run_result.stderr || "", max_out_bytes, opts)

    tx_res =
      run_in_immediate_tx(repo, fn ->
        live_task = repo.get!(Task, task.id)
        live_attempt = repo.get!(TaskAttempt, attempt.id)

        if attempt_superseded?(live_task, live_attempt) do
          mark_late_ignored!(repo, live_attempt, run.id, now_utc)
        else
          stdout_art =
            insert_artifact_record!(
              repo,
              run.id,
              task.id,
              attempt.id,
              "sandbox_stdout",
              "text/plain",
              stdout_file,
              max_out_bytes,
              @log_retention_days,
              now_utc,
              run_result.stdout_truncated
            )

          stderr_art =
            insert_artifact_record!(
              repo,
              run.id,
              task.id,
              attempt.id,
              "sandbox_stderr",
              "text/plain",
              stderr_file,
              max_out_bytes,
              @log_retention_days,
              now_utc,
              run_result.stderr_truncated
            )

          artifact_ids = [stdout_art.id, stderr_art.id]
          certainty = if run_result.status in [:passed, :failed], do: "confirmed", else: "unknown"

          summary_raw =
            if passed? do
              "Verification check `#{check_name}` PASSED on #{String.slice(candidate_sha, 0, 7)}: #{excerpt(run_result.stdout || "")}"
            else
              "Verification check `#{check_name}` FAILED (status=#{run_result.status}, exit=#{inspect(run_result.exit_code)}) on #{String.slice(candidate_sha, 0, 7)}: #{excerpt((run_result.stderr || "") <> "\n" <> (run_result.stdout || ""))}"
            end

          summary_redacted = Redactor.redact_and_truncate(summary_raw, @max_summary_bytes).content

          payload =
            Redactor.redact(%{
              "phase" => "candidate_verification",
              "kind" => if(is_binary(frozen_digest), do: "reproducer_pass", else: "check_result"),
              "check_name" => check_name,
              "status" => Atom.to_string(run_result.status),
              "exit_code" => run_result.exit_code,
              "passed" => passed?,
              "duration_ms" => run_result.duration_ms,
              "artifact_ids" => artifact_ids
            })

          evidence =
            insert_evidence_item!(repo, %{
              run_id: run.id,
              task_id: task.id,
              attempt_id: attempt.id,
              evidence_kind: "verification_check",
              certainty: certainty,
              summary_redacted: summary_redacted,
              structured_payload_json: Jason.encode!(payload),
              source_ref: "check:#{check_name}@#{String.slice(candidate_sha, 0, 12)}",
              observed_at: now_utc,
              scope_description: "Offline verification check `#{check_name}` on #{candidate_sha}",
              uncertainty_notes:
                if(certainty == "confirmed",
                  do: nil,
                  else: "Check terminated with status #{run_result.status}."
                ),
              commit_sha: candidate_sha,
              inputs_digest: policy_decision.inputs_digest,
              check_digest: policy_decision.check_digest,
              frozen_reproducer_digest: frozen_digest,
              environment_digest: env_digest,
              policy_version: project.policy_version,
              composite_binding_digest: composite_digest,
              assertions_passed: passed?,
              applicability_status: "valid"
            })

          now_iso = Validations.iso8601_usec(now_utc)
          release_sandbox_slot_for_attempt_in_tx!(repo, attempt.id)

          if passed? do
            repo.query!(
              """
              UPDATE tasks
              SET status = 'completed',
                  finding_status = 'accepted_confirmed',
                  active_attempt_id = NULL,
                  updated_at = ?1
              WHERE id = ?2
              """,
              [now_iso, task.id]
            )

            repo.query!(
              """
              UPDATE task_attempts
              SET process_status = 'exited_ok',
                  outcome_status = 'completed_valid',
                  result_commit_sha = ?1,
                  new_evidence_count = new_evidence_count + 1,
                  finished_at = ?2
              WHERE id = ?3
              """,
              [candidate_sha, now_iso, attempt.id]
            )
          else
            repo.query!(
              """
              UPDATE tasks
              SET status = 'failed',
                  finding_status = 'unverified',
                  active_attempt_id = NULL,
                  updated_at = ?1
              WHERE id = ?2
              """,
              [now_iso, task.id]
            )

            repo.query!(
              """
              UPDATE task_attempts
              SET process_status = ?1,
                  outcome_status = 'failed',
                  error_code = 'verification_check_failed',
                  error_summary = ?2,
                  new_evidence_count = new_evidence_count + 1,
                  finished_at = ?3
              WHERE id = ?4
              """,
              [process_status_for_run_result(run_result), summary_redacted, now_iso, attempt.id]
            )
          end

          event =
            Events.append_event!(
              run.id,
              %{
                event_type: if(passed?, do: "verification_passed", else: "verification_failed"),
                entity_type: "task",
                entity_id: task.id,
                actor: "verification_runner",
                occurred_at: now_utc,
                payload: %{
                  task_id: task.id,
                  attempt_id: attempt.id,
                  check_name: check_name,
                  candidate_commit_sha: candidate_sha,
                  passed: passed?,
                  evidence_id: evidence.id,
                  composite_binding_digest: composite_digest
                }
              },
              repo: repo
            )

          {:ok, {:recorded, passed?, evidence, artifact_ids, event}}
        end
      end)

    case tx_res do
      {:ok, {:late_ignored, event}} ->
        if broadcast?, do: Events.broadcast_after_commit(event)
        {:error, :attempt_superseded}

      {:ok, {:recorded, passed_val, evidence, artifact_ids, event}} ->
        if broadcast?, do: Events.broadcast_after_commit(event)

        {:ok,
         %{
           passed?: passed_val,
           evidence_ids: [evidence.id],
           evidence_item: evidence,
           artifact_ids: artifact_ids,
           run_result: run_result,
           event: event
         }}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp persist_candidate_check_evidence(
         repo,
         run,
         project,
         evidence_task,
         anchor_attempt,
         check_def,
         candidate_sha,
         frozen_digest,
         is_reproducer?,
         policy_decision,
         %RunResult{} = run_result,
         now_utc,
         opts,
         broadcast?
       ) do
    passed? = run_result.status == :passed and (run_result.exit_code in [0, nil])
    check_name = fetch_str(check_def, :name)
    env_digest = policy_decision.environment_digest || run_result.environment_digest || run.environment_digest

    composite_digest =
      Policy.compute_composite_binding_digest(%{
        commit_sha: candidate_sha,
        inputs_digest: policy_decision.inputs_digest,
        check_digest: policy_decision.check_digest,
        frozen_reproducer_digest: frozen_digest,
        environment_digest: env_digest,
        policy_version: project.policy_version
      })

    max_out_bytes = get_in(policy_decision.sandbox_spec || %{}, [:limits, :max_output_bytes]) || @default_max_output_bytes
    combined = format_sandbox_output(run_result)
    report_file = write_redacted_artifact_file!(run.id, "check_report", combined, max_out_bytes, opts)

    tx_res =
      run_in_immediate_tx(repo, fn ->
        artifact =
          insert_artifact_record!(
            repo,
            run.id,
            evidence_task.id,
            anchor_attempt.id,
            "check_report",
            "text/plain",
            report_file,
            max_out_bytes,
            @report_retention_days,
            now_utc,
            run_result.stdout_truncated or run_result.stderr_truncated
          )

        summary_raw =
          if passed? do
            "Candidate check `#{check_name}` PASSED on #{String.slice(candidate_sha, 0, 7)}: #{excerpt(run_result.stdout || "")}"
          else
            "Candidate check `#{check_name}` FAILED on #{String.slice(candidate_sha, 0, 7)}: #{excerpt((run_result.stderr || "") <> "\n" <> (run_result.stdout || ""))}"
          end

        summary_redacted = Redactor.redact_and_truncate(summary_raw, @max_summary_bytes).content
        certainty = if run_result.status in [:passed, :failed], do: "confirmed", else: "unknown"

        payload =
          Redactor.redact(%{
            "phase" => "candidate_verification",
            "kind" => if(is_reproducer?, do: "reproducer_pass", else: "check_result"),
            "check_name" => check_name,
            "reproducer_verified" => is_reproducer? and passed?,
            "status" => Atom.to_string(run_result.status),
            "exit_code" => run_result.exit_code,
            "passed" => passed?,
            "duration_ms" => run_result.duration_ms,
            "artifact_ids" => [artifact.id]
          })

        evidence =
          insert_evidence_item!(repo, %{
            run_id: run.id,
            task_id: evidence_task.id,
            attempt_id: anchor_attempt.id,
            evidence_kind: "verification_check",
            certainty: certainty,
            summary_redacted: summary_redacted,
            structured_payload_json: Jason.encode!(payload),
            source_ref: "check:#{check_name}@#{String.slice(candidate_sha, 0, 12)}",
            observed_at: now_utc,
            scope_description: "Offline candidate verification `#{check_name}` on #{candidate_sha}",
            uncertainty_notes:
              if(certainty == "confirmed", do: nil, else: "Check ended with status #{run_result.status}."),
            commit_sha: candidate_sha,
            inputs_digest: policy_decision.inputs_digest,
            check_digest: policy_decision.check_digest,
            frozen_reproducer_digest: frozen_digest,
            environment_digest: env_digest,
            policy_version: project.policy_version,
            composite_binding_digest: composite_digest,
            assertions_passed: passed?,
            applicability_status: "valid"
          })

        event =
          Events.append_event!(
            run.id,
            %{
              event_type: if(passed?, do: "candidate_check_passed", else: "candidate_check_failed"),
              entity_type: "evidence_item",
              entity_id: evidence.id,
              actor: "verification_runner",
              occurred_at: now_utc,
              payload: %{
                check_name: check_name,
                candidate_commit_sha: candidate_sha,
                passed: passed?,
                is_reproducer: is_reproducer?,
                evidence_id: evidence.id,
                artifact_id: artifact.id,
                composite_binding_digest: composite_digest
              }
            },
            repo: repo
          )

        {:ok, {evidence, artifact, event}}
      end)

    case tx_res do
      {:ok, {evidence, artifact, event}} ->
        if broadcast? and not repo.in_transaction?(), do: Events.broadcast_after_commit(event)

        {:ok,
         %{
           check_name: check_name,
           is_reproducer?: is_reproducer?,
           passed?: passed?,
           evidence_item: evidence,
           artifact_id: artifact.id,
           run_result: run_result
         }}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # ---------------------------------------------------------------------------
  # Reproducer Snapshot & Integrity Helpers
  # ---------------------------------------------------------------------------

  defp compute_reproducer_snapshot(check_def, commit_sha, mirror_path, fixtures, opts) do
    check_digest = Policy.compute_check_digest(check_def)
    repro_path = Keyword.get(opts, :reproducer_path) || infer_reproducer_path(check_def)

    fixture_digests =
      fixtures
      |> Enum.map(fn f -> f[:sha256] || f["sha256"] end)
      |> Enum.reject(&is_nil/1)
      |> Enum.sort()

    content_sha_result =
      cond do
        is_binary(Keyword.get(opts, :reproducer_content)) ->
          {:ok, Validations.sha256_hex(Keyword.get(opts, :reproducer_content))}

        is_binary(repro_path) ->
          case read_reproducer_bytes(repro_path, commit_sha, mirror_path, opts) do
            {:ok, bytes} -> {:ok, Validations.sha256_hex(bytes)}
            {:error, :no_source_available} -> {:ok, nil}
            {:error, reason} -> {:error, {:reproducer_unreadable, repro_path, reason}}
          end

        true ->
          {:ok, nil}
      end

    with {:ok, content_sha} <- content_sha_result do
      frozen_digest =
        compute_frozen_reproducer_digest(%{
          check_digest: check_digest,
          command: check_def["command"] || check_def[:command],
          reproducer_path: repro_path,
          reproducer_content_sha256: content_sha,
          fixture_digests: fixture_digests
        })

      {:ok,
       %{
         reproducer_path: repro_path,
         reproducer_content_sha256: content_sha,
         fixture_digests: fixture_digests,
         check_digest: check_digest,
         frozen_reproducer_digest: frozen_digest
       }}
    end
  end

  defp maybe_verify_frozen_reproducer(_repo, %Run{frozen_reproducer_digest: nil}, _project, _check_def, _sha, _mirror, _fixtures, _opts),
    do: :ok

  defp maybe_verify_frozen_reproducer(repo, run, project, check_def, candidate_sha, mirror_path, _fixtures, opts) do
    verify_reproducer_integrity(
      run,
      project,
      candidate_sha,
      opts
      |> Keyword.put(:repo, repo)
      |> Keyword.put(:mirror_path, mirror_path)
      |> Keyword.put_new(:reproducer_check_name, fetch_str(check_def, :name))
    )
  end

  defp read_reproducer_bytes(repro_path, commit_sha, mirror_path, opts) do
    worktree_path = Keyword.get(opts, :worktree_path)
    source_path = Keyword.get(opts, :source_path)

    cond do
      is_binary(worktree_path) and File.dir?(worktree_path) ->
        File.read(Path.join(worktree_path, repro_path))

      is_binary(mirror_path) and File.exists?(Path.join(mirror_path, "HEAD")) ->
        CLI.run_in_repo(mirror_path, ["show", "#{commit_sha}:#{repro_path}"],
          bare: true,
          read_only: true
        )

      is_binary(source_path) and File.dir?(source_path) ->
        File.read(Path.join(source_path, repro_path))

      true ->
        {:error, :no_source_available}
    end
  end

  defp infer_reproducer_path(check_def) when is_map(check_def) do
    explicit = fetch_str(check_def, :reproducer_path) || fetch_str(check_def, :test_path)

    if is_binary(explicit) do
      String.trim_leading(explicit, "./")
    else
      tokens =
        case fetch_any(check_def, :command) do
          list when is_list(list) -> Enum.map(list, &to_string/1)
          str when is_binary(str) -> String.split(str, ~r/\s+/, trim: true)
          _ -> []
        end

      tokens
      |> Enum.find(fn tok ->
        not String.starts_with?(tok, "-") and
          (String.starts_with?(tok, "test/") or
             String.ends_with?(tok, [".exs", ".ex", ".sh", ".py", ".rb", ".js", ".ts"]))
      end)
      |> case do
        nil -> nil
        path -> String.trim_leading(path, "./")
      end
    end
  end

  defp infer_reproducer_path(_), do: nil

  defp load_baseline_reproducer_meta(repo, run_id) do
    ev =
      EvidenceItem
      |> where([e], e.run_id == ^run_id and e.evidence_kind == "reproduction_failure")
      |> order_by([e], desc: e.created_at)
      |> limit(1)
      |> repo.one()

    case ev do
      %EvidenceItem{} = item ->
        payload = decode_json_map(item.structured_payload_json)

        %{
          check_name: payload["check_name"],
          command: payload["command"],
          reproducer_path: payload["reproducer_path"],
          reproducer_content_sha256: payload["reproducer_content_sha256"],
          fixture_digests: payload["fixture_digests"] || [],
          check_digest: item.check_digest
        }

      nil ->
        repro_task =
          Task
          |> where([t], t.run_id == ^run_id and t.kind == "reproduce")
          |> order_by([t], desc: t.inserted_at)
          |> limit(1)
          |> repo.one()

        %{check_name: repro_task && repro_task.check_name}
    end
  end

  defp reproducer_failed_as_expected?(%RunResult{status: :failed, exit_code: code} = res, check_def, opts)
       when is_nil(code) or code != 0 do
    pattern = Keyword.get(opts, :expected_error_pattern) || fetch_str(check_def, :expected_error_pattern)

    case pattern do
      nil ->
        true

      %Regex{} = regex ->
        Regex.match?(regex, (res.stderr || "") <> "\n" <> (res.stdout || ""))

      substr when is_binary(substr) ->
        String.contains?((res.stderr || "") <> "\n" <> (res.stdout || ""), substr)
    end
  end

  defp reproducer_failed_as_expected?(_res, _check_def, _opts), do: false

  # ---------------------------------------------------------------------------
  # Candidate Check Plan Resolution
  # ---------------------------------------------------------------------------

  defp resolve_candidate_check_plans(repo, run, project, anchor_task, opts) do
    named_checks = decode_json_list(project.named_checks_json)
    baseline_meta = if run.frozen_reproducer_digest, do: load_baseline_reproducer_meta(repo, run.id), else: %{}
    repro_check_name = Keyword.get(opts, :reproducer_check_name) || baseline_meta[:check_name]

    verify_tasks =
      Task
      |> where([t], t.run_id == ^run.id and t.kind == "verify" and t.status not in ["superseded", "cancelled"])
      |> order_by([t], asc: t.priority, asc: t.inserted_at)
      |> repo.all()

    explicit_names = Keyword.get(opts, :check_names)

    plans =
      cond do
        is_list(explicit_names) and explicit_names != [] ->
          Enum.map(explicit_names, fn name ->
            vt = Enum.find(verify_tasks, &(&1.check_name == name))

            %{
              check_name: name,
              evidence_task: vt || anchor_task,
              input_refs: decode_json_list((vt || anchor_task).input_refs_json),
              is_reproducer?: name == repro_check_name
            }
          end)

        true ->
          repro_entries =
            if is_binary(repro_check_name) do
              repro_task =
                Task
                |> where([t], t.run_id == ^run.id and t.kind == "reproduce")
                |> order_by([t], desc: t.inserted_at)
                |> limit(1)
                |> repo.one()

              vt = Enum.find(verify_tasks, &(&1.check_name == repro_check_name))

              [
                %{
                  check_name: repro_check_name,
                  evidence_task: vt || anchor_task,
                  input_refs: decode_json_list((vt || repro_task || anchor_task).input_refs_json),
                  is_reproducer?: true
                }
              ]
            else
              []
            end

          verify_entries =
            verify_tasks
            |> Enum.reject(&(&1.check_name == repro_check_name or is_nil(&1.check_name)))
            |> Enum.map(fn vt ->
              %{
                check_name: vt.check_name,
                evidence_task: vt,
                input_refs: decode_json_list(vt.input_refs_json),
                is_reproducer?: false
              }
            end)

          combined = repro_entries ++ verify_entries

          if combined != [] do
            combined
          else
            # Fallback to project's preapproved offline checks
            named_checks
            |> Enum.filter(fn c -> is_map(c) and c["preapproved_offline"] == true end)
            |> Enum.map(fn c ->
              %{
                check_name: c["name"],
                evidence_task: anchor_task,
                input_refs: decode_json_list(anchor_task.input_refs_json),
                is_reproducer?: false
              }
            end)
          end
      end

    Enum.reduce_while(plans, {:ok, []}, fn plan, {:ok, acc} ->
      case resolve_check_definition(project, plan.check_name) do
        {:ok, check_def} -> {:cont, {:ok, [Map.put(plan, :check_def, check_def) | acc]}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, []} -> {:error, :no_registered_checks_to_verify}
      {:ok, list} -> {:ok, Enum.reverse(list)}
      {:error, reason} -> {:error, reason}
    end
  end

  defp resolve_verification_anchor(repo, run_id, opts) do
    task_id = Keyword.get(opts, :task_id)
    attempt_id = Keyword.get(opts, :attempt_id)

    cond do
      is_binary(task_id) and is_binary(attempt_id) ->
        with %Task{run_id: ^run_id} = task <- repo.get(Task, task_id),
             %TaskAttempt{run_id: ^run_id} = attempt <- repo.get(TaskAttempt, attempt_id) do
          {:ok, task, attempt}
        else
          _ -> {:error, :anchor_task_or_attempt_not_found}
        end

      true ->
        attempt =
          TaskAttempt
          |> where([a], a.run_id == ^run_id)
          |> order_by([a], desc: a.started_at)
          |> limit(1)
          |> repo.one()

        case attempt do
          %TaskAttempt{} = a ->
            {:ok, repo.get!(Task, a.task_id), a}

          nil ->
            {:error, :no_task_attempt_for_evidence}
        end
    end
  end

  # ---------------------------------------------------------------------------
  # Source Snapshot, Fixtures, Locks & DB Helpers
  # ---------------------------------------------------------------------------

  defp with_readonly_source(mirror_path, commit_sha, opts, fun) do
    explicit = Keyword.get(opts, :source_path)

    cond do
      is_binary(explicit) ->
        fun.(explicit)

      is_binary(mirror_path) and File.exists?(Path.join(mirror_path, "HEAD")) ->
        dest_dir =
          Path.join(
            System.tmp_dir!(),
            "beam_verify_src_#{System.unique_integer([:positive, :monotonic])}"
          )

        case Mirror.export_readonly_snapshot(mirror_path, commit_sha, dest_dir) do
          {:ok, %{path: path}} ->
            try do
              fun.(path)
            after
              _ = Mirror.cleanup_readonly_snapshot(path)
            end

          {:error, reason} ->
            {:error, reason}
        end

      true ->
        fun.(nil)
    end
  end

  defp extract_and_verify_fixtures(input_refs) when is_list(input_refs) do
    Enum.reduce_while(input_refs, {:ok, []}, fn ref, {:ok, acc} ->
      host_path = is_map(ref) && (ref["host_path"] || ref[:host_path])

      if is_binary(host_path) and host_path != "" do
        expected_sha = ref["sha256"] || ref[:sha256]
        mount_as = ref["mount_as"] || ref[:mount_as] || "/work/fixtures/" <> Path.basename(host_path)

        case verify_fixture_file(host_path, expected_sha) do
          {:ok, actual_sha} ->
            fixture = %{host_path: host_path, mount_as: mount_as, sha256: actual_sha}
            {:cont, {:ok, [fixture | acc]}}

          {:error, reason} ->
            {:halt, {:error, reason}}
        end
      else
        {:cont, {:ok, acc}}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      {:error, reason} -> {:error, reason}
    end
  end

  defp verify_fixture_file(host_path, expected_sha) do
    case File.read(host_path) do
      {:ok, bytes} ->
        actual_sha = Validations.sha256_hex(bytes)

        if is_binary(expected_sha) and expected_sha != "" and actual_sha != expected_sha do
          {:error, {:fixture_integrity_mismatch, host_path}}
        else
          {:ok, actual_sha}
        end

      {:error, reason} ->
        {:error, {:fixture_unreadable, host_path, reason}}
    end
  end

  defp acquire_sandbox_slot(repo, run_id, task_id, attempt_id, token, now_utc) do
    now_iso = Validations.iso8601_usec(now_utc)
    lease_exp_iso = now_utc |> DateTime.add(@default_lease_ttl_sec, :second) |> Validations.iso8601_usec()

    run_in_immediate_tx(repo, fn ->
      %{num_rows: changed} =
        repo.query!(
          """
          UPDATE resource_locks
          SET owner_run_id = ?1,
              owner_task_id = ?2,
              owner_attempt_id = ?3,
              owner_token = ?4,
              acquired_at = ?5,
              lease_expires_at = ?6
          WHERE lock_name = 'sandbox_slot' AND owner_attempt_id IS NULL
          """,
          [run_id, task_id, attempt_id, token, now_iso, lease_exp_iso]
        )

      if changed == 1 do
        {:ok, :acquired}
      else
        {:error, {:lock_unavailable, "sandbox_slot"}}
      end
    end)
    |> case do
      {:ok, :acquired} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp release_sandbox_slot_by_token(repo, token) do
    _ =
      run_in_immediate_tx(repo, fn ->
        repo.query!(
          """
          UPDATE resource_locks
          SET owner_run_id = NULL,
              owner_task_id = NULL,
              owner_attempt_id = NULL,
              owner_token = NULL,
              acquired_at = NULL,
              lease_expires_at = NULL
          WHERE lock_name = 'sandbox_slot' AND owner_token = ?1
          """,
          [token]
        )

        {:ok, :released}
      end)

    :ok
  rescue
    _ -> :ok
  end

  defp release_sandbox_slot_for_attempt(repo, attempt_id) do
    _ =
      run_in_immediate_tx(repo, fn ->
        release_sandbox_slot_for_attempt_in_tx!(repo, attempt_id)
        {:ok, :released}
      end)

    :ok
  rescue
    _ -> :ok
  end

  defp release_sandbox_slot_for_attempt_in_tx!(repo, attempt_id) do
    repo.query!(
      """
      UPDATE resource_locks
      SET owner_run_id = NULL,
          owner_task_id = NULL,
          owner_attempt_id = NULL,
          owner_token = NULL,
          acquired_at = NULL,
          lease_expires_at = NULL
      WHERE lock_name = 'sandbox_slot' AND owner_attempt_id = ?1
      """,
      [attempt_id]
    )

    :ok
  end

  defp record_reproducer_tampered!(repo, run_id, task, attempt, candidate_sha, now_utc, broadcast?) do
    now_iso = Validations.iso8601_usec(now_utc)

    tx_res =
      run_in_immediate_tx(repo, fn ->
        if task do
          repo.query!(
            """
            UPDATE tasks
            SET status = 'failed',
                finding_status = 'unverified',
                active_attempt_id = NULL,
                updated_at = ?1
            WHERE id = ?2
            """,
            [now_iso, task.id]
          )
        end

        if attempt do
          repo.query!(
            """
            UPDATE task_attempts
            SET outcome_status = 'failed',
                error_code = 'reproducer_tampered',
                error_summary = 'Frozen reproducer test was modified on candidate commit',
                finished_at = ?1
            WHERE id = ?2
            """,
            [now_iso, attempt.id]
          )
        end

        event =
          Events.append_event!(
            run_id,
            %{
              event_type: "reproducer_tampered",
              entity_type: if(task, do: "task", else: "run"),
              entity_id: (task && task.id) || run_id,
              actor: "verification_runner",
              occurred_at: now_utc,
              payload: %{
                candidate_commit_sha: candidate_sha,
                task_id: task && task.id,
                attempt_id: attempt && attempt.id
              }
            },
            repo: repo
          )

        {:ok, event}
      end)

    case tx_res do
      {:ok, event} when broadcast? -> Events.broadcast_after_commit(event)
      _ -> :ok
    end
  end

  defp maybe_mark_attempt_failed_on_error(repo, task, attempt, reason, now_utc, broadcast?) do
    # If blocked by policy, Approvals.create_blocked_record already moved task to blocked.
    if match?({:policy_blocked, _}, reason) do
      :ok
    else
      now_iso = Validations.iso8601_usec(now_utc)
      summary = reason |> inspect() |> Redactor.redact()

      tx_res =
        run_in_immediate_tx(repo, fn ->
          repo.query!(
            """
            UPDATE task_attempts
            SET process_status = 'exited_error',
                outcome_status = 'failed',
                error_code = 'verification_error',
                error_summary = ?1,
                finished_at = ?2
            WHERE id = ?3 AND outcome_status = 'in_progress'
            """,
            [summary, now_iso, attempt.id]
          )

          repo.query!(
            """
            UPDATE tasks
            SET status = 'failed',
                finding_status = 'unverified',
                active_attempt_id = NULL,
                updated_at = ?1
            WHERE id = ?2 AND active_attempt_id = ?3
            """,
            [now_iso, task.id, attempt.id]
          )

          event =
            Events.append_event!(
              task.run_id,
              %{
                event_type: "verification_error",
                entity_type: "task",
                entity_id: task.id,
                actor: "verification_runner",
                occurred_at: now_utc,
                payload: %{task_id: task.id, attempt_id: attempt.id, error: summary}
              },
              repo: repo
            )

          {:ok, event}
        end)

      case tx_res do
        {:ok, event} when broadcast? -> Events.broadcast_after_commit(event)
        _ -> :ok
      end
    end
  end

  defp mark_late_ignored!(repo, attempt, run_id, now_utc) do
    now_iso = Validations.iso8601_usec(now_utc)
    release_sandbox_slot_for_attempt_in_tx!(repo, attempt.id)

    repo.query!(
      """
      UPDATE task_attempts
      SET outcome_status = 'late_ignored',
          finished_at = COALESCE(finished_at, ?1)
      WHERE id = ?2
      """,
      [now_iso, attempt.id]
    )

    event =
      Events.append_event!(
        run_id,
        %{
          event_type: "late_result_ignored",
          entity_type: "task_attempt",
          entity_id: attempt.id,
          actor: "verification_runner",
          occurred_at: now_utc,
          payload: %{attempt_id: attempt.id, task_id: attempt.task_id}
        },
        repo: repo
      )

    {:ok, {:late_ignored, event}}
  end

  defp write_redacted_artifact_file!(run_id, kind, raw_content, max_bytes, opts) do
    capped = Redactor.redact_and_truncate(raw_content || "", max_bytes)
    artifacts_root = Keyword.get(opts, :artifacts_dir) || default_artifacts_dir()
    dir = Path.join(artifacts_root, run_id)
    File.mkdir_p!(dir)
    filename = "#{kind}_#{Validations.uuid7()}.log"
    path = Path.join(dir, filename)
    File.write!(path, capped.content)

    %{
      storage_path: path,
      sha256_digest: Validations.sha256_hex(capped.content),
      byte_size: capped.byte_size,
      was_truncated: capped.was_truncated
    }
  end

  defp insert_artifact_record!(
         repo,
         run_id,
         task_id,
         attempt_id,
         artifact_kind,
         content_type,
         file_info,
         max_bytes,
         retention_days,
         now_utc,
         extra_truncated? \\ false
       ) do
    cs =
      ArtifactRecord.changeset(%ArtifactRecord{}, %{
        id: Validations.uuid7(),
        run_id: run_id,
        task_id: task_id,
        attempt_id: attempt_id,
        artifact_kind: artifact_kind,
        storage_path: file_info.storage_path,
        content_type: content_type,
        sha256_digest: file_info.sha256_digest,
        byte_size: file_info.byte_size,
        max_bytes_limit: max(max_bytes, file_info.byte_size),
        was_truncated: file_info.was_truncated or extra_truncated?,
        redaction_status: "redacted",
        redaction_rules_version: 1,
        retention_expires_at: DateTime.add(now_utc, retention_days * 86_400, :second),
        created_at: now_utc
      })

    repo.insert!(cs)
  end

  defp insert_evidence_item!(repo, attrs) do
    cs = EvidenceItem.changeset(%EvidenceItem{}, Map.put_new(attrs, :id, Validations.uuid7()))
    repo.insert!(cs)
  end

  defp load_task_context(repo, task_id, attempt_id) do
    with %Task{} = task <- repo.get(Task, task_id),
         %TaskAttempt{task_id: ^task_id} = attempt <- repo.get(TaskAttempt, attempt_id),
         %Run{} = run <- repo.get(Run, task.run_id),
         %Project{} = project <- repo.get(Project, run.project_id) do
      {:ok, task, attempt, run, project}
    else
      nil -> {:error, :not_found}
      _ -> {:error, :attempt_task_mismatch}
    end
  end

  defp ensure_attempt_live(task, attempt) do
    if attempt_superseded?(task, attempt) do
      {:error, :attempt_superseded}
    else
      :ok
    end
  end

  defp attempt_superseded?(task, attempt) do
    not is_nil(attempt.superseded_at) or
      attempt.outcome_status in ["superseded", "late_ignored"] or
      (not is_nil(task.active_attempt_id) and task.active_attempt_id != attempt.id)
  end

  defp resolve_check_definition(_project, nil), do: {:error, :missing_check_name}

  defp resolve_check_definition(project, check_name) when is_binary(check_name) do
    checks = decode_json_list(project.named_checks_json)

    case Enum.find(checks, fn c -> is_map(c) and fetch_str(c, :name) == check_name end) do
      nil -> {:error, {:unregistered_check, check_name}}
      check -> {:ok, check}
    end
  end

  defp check_definition_drift(_project, _check_name, nil), do: :ok
  defp check_definition_drift(_project, nil, _ev_check_digest), do: :ok

  defp check_definition_drift(project, check_name, ev_check_digest) do
    checks =
      case fetch_any(project, :named_checks) do
        list when is_list(list) -> list
        _ -> decode_json_list(fetch_str(project, :named_checks_json))
      end

    case Enum.find(checks, fn c -> is_map(c) and fetch_str(c, :name) == check_name end) do
      nil ->
        {:invalidated, :invalidated_check_changed}

      check ->
        if Policy.compute_check_digest(check) == ev_check_digest do
          :ok
        else
          {:invalidated, :invalidated_check_changed}
        end
    end
  end

  defp extract_check_name_from_evidence(evidence_item) do
    payload =
      evidence_item
      |> fetch_str(:structured_payload_json)
      |> decode_json_map()

    payload["check_name"]
  end

  defp stale_by_ttl?(%DateTime{} = observed_at, ttl_sec, %DateTime{} = now_utc)
       when is_integer(ttl_sec) and ttl_sec > 0 do
    DateTime.diff(now_utc, observed_at, :second) > ttl_sec
  end

  defp stale_by_ttl?(observed_iso, ttl_sec, now_utc)
       when is_binary(observed_iso) and is_integer(ttl_sec) and ttl_sec > 0 do
    case Validations.parse_utc_datetime(observed_iso) do
      {:ok, %DateTime{} = dt} -> stale_by_ttl?(dt, ttl_sec, now_utc)
      _ -> false
    end
  end

  defp stale_by_ttl?(_, _, _), do: false

  defp safe_status_atom("stale_age"), do: :stale_age
  defp safe_status_atom("invalidated_commit_changed"), do: :invalidated_commit_changed
  defp safe_status_atom("invalidated_inputs_changed"), do: :invalidated_inputs_changed
  defp safe_status_atom("invalidated_check_changed"), do: :invalidated_check_changed
  defp safe_status_atom("invalidated_env_changed"), do: :invalidated_env_changed
  defp safe_status_atom("invalidated_superseded"), do: :invalidated_superseded
  defp safe_status_atom(_), do: :invalidated

  defp process_status_for_run_result(%RunResult{status: :passed}), do: "exited_ok"
  defp process_status_for_run_result(%RunResult{status: :timed_out}), do: "timed_out"
  defp process_status_for_run_result(%RunResult{status: :cancelled}), do: "cancelled"
  defp process_status_for_run_result(_), do: "exited_error"

  defp format_sandbox_output(%RunResult{} = res) do
    [
      "status: #{res.status}",
      "exit_code: #{inspect(res.exit_code)}",
      "--- STDOUT ---",
      res.stdout || "",
      "--- STDERR ---",
      res.stderr || ""
    ]
    |> Enum.join("\n")
  end

  defp excerpt(text) when is_binary(text) do
    text
    |> String.trim()
    |> String.replace(~r/\s+/, " ")
    |> String.slice(0, 300)
  end

  defp default_artifacts_dir do
    data_dir =
      Application.get_env(:beam, :data_dir) ||
        Path.join(System.tmp_dir!(), "beam_data")

    Path.join(data_dir, "artifacts")
  end

  defp run_in_immediate_tx(repo, fun) do
    if repo.in_transaction?() do
      fun.()
    else
      case repo.transaction(
             fn ->
               case fun.() do
                 {:ok, val} -> val
                 {:error, reason} -> repo.rollback(reason)
               end
             end,
             mode: :immediate
           ) do
        {:ok, val} -> {:ok, val}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  defp decode_json_list(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> list
      _ -> []
    end
  end

  defp decode_json_list(_), do: []

  defp decode_json_map(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  defp decode_json_map(_), do: %{}

  defp fetch_any(map, key) when is_map(map) and is_atom(key) do
    case Map.fetch(map, key) do
      {:ok, val} when not is_nil(val) -> val
      _ -> Map.get(map, Atom.to_string(key))
    end
  end

  defp fetch_any(_, _), do: nil

  defp fetch_str(map, key) do
    case fetch_any(map, key) do
      s when is_binary(s) ->
        trimmed = String.trim(s)
        if trimmed == "", do: nil, else: trimmed

      _ ->
        nil
    end
  end

  defp fetch_int(map, key) do
    case fetch_any(map, key) do
      n when is_integer(n) -> n
      _ -> nil
    end
  end

  defp with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  defp with_optional_dynamic_repo(repo, dynamic_pid, fun) do
    prev = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(prev)
    end
  end
end
