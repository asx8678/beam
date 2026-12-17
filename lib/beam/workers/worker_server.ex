defmodule Beam.Workers.WorkerServer do
  @moduledoc """
  Ephemeral per-attempt worker (`GenServer`, mandatory `restart: :temporary`,
  registered in `Beam.RunRegistry` under `{:worker, attempt_id}`).

  Executes a single claimed `task_attempt` by `task.kind`:
  - `investigate`: isolated read-only directory (zero Git worktree!), Kiro ACP
    session with pre-dispatch capability/effort verification (handling
    `config_mismatch` cleanly without ever spending Opus), records redacted cited
    findings (`evidence_items`) + `accepted_confirmed` or `accepted_unknown`,
    honors `late_ignored` for superseded attempts, and reports 429 throttle
    backpressure to `Beam.Scheduler`.
  - `reproduce`: delegates to `Beam.Verification.Runner.run_reproducer/3`.
  - `edit`: creates a dedicated detached `Beam.Git.Worktree`, executes Kiro
    ACP edit prompt scoped to reserved paths, moves task to
    `awaiting_integration`, and delegates to `Beam.Git.Integrator.integrate_attempt/2`.
  - `verify`: delegates to `Beam.Verification.Runner.run_verification/3`.
  - `publish`: delegates to `Beam.Publishing.publish_task_attempt/2`.
  """

  use GenServer, restart: :temporary

  import Ecto.Query

  alias Beam.{Budget, Events, Publishing, Redactor, Repo, Scheduler}
  alias Beam.ACP.{BriefBuilder, Client}
  alias Beam.ACP.Client.{ConfigTarget, Mismatch, PromptRequest, PromptResult, SessionSpec}
  alias Beam.Auth.LocalSession
  alias Beam.Git.{Integrator, Mirror, Worktree}
  alias Beam.Routing.Policy
  alias Beam.Schemas.{Project, Run, Task, TaskAttempt, TaskWriteReservation, Validations}
  alias Beam.Verification.Runner, as: VerificationRunner
  alias Beam.Workflow.RevisionEngine

  defstruct [
    :attempt_id,
    :run_id,
    :task_id,
    :repo,
    :dynamic_repo,
    :scheduler_server,
    :notify_pid,
    :acp_opts,
    :integrator_opts,
    :runner_opts,
    :publish_opts,
    :state_dir,
    :acp_pid,
    :current_turn_id,
    :isolated_workdir,
    :worktree_path,
    :edit_hook,
    cancelled?: false
  ]

  # ---------------------------------------------------------------------------
  # Public API
  # ---------------------------------------------------------------------------

  @spec start_link(String.t(), keyword()) :: GenServer.on_start()
  def start_link(attempt_id, opts \\ []) when is_binary(attempt_id) and is_list(opts) do
    gen_opts =
      if Keyword.get(opts, :register, true) and Process.whereis(Beam.RunRegistry) != nil do
        [name: via_tuple(attempt_id)]
      else
        []
      end

    GenServer.start_link(__MODULE__, {attempt_id, opts}, gen_opts)
  end

  @doc """
  Registry `via` tuple for `{:worker, attempt_id}`.
  """
  @spec via_tuple(String.t()) :: {:via, Registry, {module(), {:worker, String.t()}}}
  def via_tuple(attempt_id) when is_binary(attempt_id) do
    {:via, Registry, {Beam.RunRegistry, {:worker, attempt_id}}}
  end

  @doc """
  Looks up the live `WorkerServer` PID for `attempt_id` in `Beam.RunRegistry`.
  """
  @spec whereis(String.t()) :: pid() | nil
  def whereis(attempt_id) when is_binary(attempt_id) do
    if Process.whereis(Beam.RunRegistry) != nil do
      case Registry.lookup(Beam.RunRegistry, {:worker, attempt_id}) do
        [{pid, _}] -> pid
        [] -> nil
      end
    else
      nil
    end
  end

  @doc """
  Requests cancellation of an active worker attempt (by `attempt_id` or `pid`).
  """
  @spec cancel(String.t() | pid()) :: :ok
  def cancel(pid) when is_pid(pid) do
    if Process.alive?(pid) do
      GenServer.cast(pid, :cancel)
    end

    :ok
  end

  def cancel(attempt_id) when is_binary(attempt_id) do
    case whereis(attempt_id) do
      nil -> :ok
      pid -> cancel(pid)
    end
  end

  # ---------------------------------------------------------------------------
  # GenServer Callbacks
  # ---------------------------------------------------------------------------

  @impl true
  def init({attempt_id, opts}) do
    repo = Keyword.get(opts, :repo, Repo)
    dynamic_repo = Keyword.get(opts, :dynamic_repo)

    if is_pid(dynamic_repo) do
      repo.put_dynamic_repo(dynamic_repo)
    end

    state = %__MODULE__{
      attempt_id: attempt_id,
      repo: repo,
      dynamic_repo: dynamic_repo,
      scheduler_server: Keyword.get(opts, :scheduler_server, Scheduler),
      notify_pid: Keyword.get(opts, :notify_pid),
      acp_opts: Keyword.get(opts, :acp_opts, []),
      integrator_opts: Keyword.get(opts, :integrator_opts, []),
      runner_opts: Keyword.get(opts, :runner_opts, []),
      publish_opts: Keyword.get(opts, :publish_opts, []),
      state_dir: Keyword.get(opts, :state_dir, LocalSession.state_dir()),
      edit_hook: Keyword.get(opts, :edit_hook)
    }

    send(self(), :execute)
    {:ok, state}
  end

  @impl true
  def handle_cast(:cancel, state) do
    if is_pid(state.acp_pid) and Process.alive?(state.acp_pid) do
      if is_binary(state.current_turn_id) do
        _ = Client.cancel_turn(state.acp_pid, state.current_turn_id, state.acp_opts)
      end

      _ = Client.stop_session(state.acp_pid, :cancelled, state.acp_opts)
    end

    {:noreply, %{state | cancelled?: true}}
  end

  @impl true
  def handle_info(:execute, state) do
    {outcome, final_state} = run_attempt(state)
    notify_completion(final_state, outcome)
    {:stop, :normal, final_state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    if is_pid(state.acp_pid) and Process.alive?(state.acp_pid) do
      _ = Client.stop_session(state.acp_pid, :worker_terminated, state.acp_opts)
    end

    if is_binary(state.isolated_workdir) do
      _ = Mirror.cleanup_readonly_snapshot(state.isolated_workdir)
    end

    :ok
  end

  # ---------------------------------------------------------------------------
  # Attempt Execution Dispatcher
  # ---------------------------------------------------------------------------

  defp run_attempt(state) do
    repo = state.repo

    case load_context(repo, state.attempt_id) do
      {:error, reason} ->
        {{:error, reason}, state}

      {:ok, %{attempt: attempt, task: task, run: run, project: project}} ->
        state = %{state | run_id: run.id, task_id: task.id}

        if attempt.outcome_status != "in_progress" or not is_nil(attempt.superseded_at) or
             task.active_attempt_id != attempt.id do
          mark_late_ignored!(repo, attempt, task)
          {{:ok, :late_ignored}, state}
        else
          mark_attempt_running!(repo, attempt, task)

          case task.kind do
            "investigate" ->
              execute_investigate(state, attempt, task, run, project)

            "reproduce" ->
              execute_reproduce(state, attempt, task)

            "edit" ->
              execute_edit(state, attempt, task, run, project)

            "verify" ->
              execute_verify(state, attempt, task)

            "publish" ->
              execute_publish(state, attempt, task, run)

            other ->
              fail_attempt!(repo, attempt, task, "unsupported_task_kind", "Unsupported kind #{inspect(other)}")
              {{:error, {:unsupported_task_kind, other}}, state}
          end
        end
    end
  end

  # ---------------------------------------------------------------------------
  # 1. Investigate (Read-Only Isolated Dir — ZERO Git Worktree!)
  # ---------------------------------------------------------------------------

  defp execute_investigate(state, attempt, task, run, project) do
    repo = state.repo

    with :ok <- assert_investigate_readonly(task),
         {:ok, workdir} <- prepare_isolated_readonly_workdir(state, attempt, task, project) do
      state = %{state | isolated_workdir: workdir}
      update_attempt_workdir!(repo, attempt.id, workdir)

      try do
        run_investigate_acp(state, attempt, task, run, workdir)
      after
        _ = Mirror.cleanup_readonly_snapshot(workdir)
      end
    else
      {:error, reason} ->
        fail_attempt!(repo, attempt, task, "workdir_setup_failed", inspect(reason))
        {{:error, reason}, state}
    end
  end

  defp run_investigate_acp(state, attempt, task, run, workdir) do
    repo = state.repo
    {requested_planner, config_target} = target_for_task(task)
    is_public? = public_research_task?(task)
    role = if is_public?, do: :public_research, else: :investigate

    spec = %SessionSpec{
      session_id: "worker_#{attempt.id}",
      run_id: run.id,
      task_id: task.id,
      attempt_id: attempt.id,
      cwd: workdir,
      role: role,
      allow_workspace_write: false,
      metadata: %{task_logical_key: task.logical_key, task_kind: task.kind}
    }

    case Client.start_session(spec, state.acp_opts) do
      {:ok, acp_pid, _caps} ->
        state = %{state | acp_pid: acp_pid}

        try do
          case configure_with_mismatch_handling(acp_pid, requested_planner, config_target, run, attempt, task, state) do
            {:ok, active_cfg} ->
              update_attempt_verified_effort!(repo, attempt.id, active_cfg.effort)

              {:ok, prompt_info} =
                BriefBuilder.build_haiku_assignment(%{
                  kind: if(is_public?, do: "public_research", else: "investigate"),
                  objective: task.objective,
                  question: task.objective,
                  deliverable: task.expected_deliverable,
                  commit_sha: attempt.base_commit_sha,
                  acceptance_criteria: decode_json_list(task.acceptance_criteria_json),
                  input_refs: decode_json_list(task.input_refs_json),
                  write_paths: []
                })

              turn_id = "turn_#{attempt.id}"
              state = %{state | current_turn_id: turn_id}

              req = %PromptRequest{
                turn_id: turn_id,
                prompt: prompt_info.text,
                metadata: %{run_id: run.id, task_id: task.id, attempt_id: attempt.id}
              }

              case Client.send_prompt(acp_pid, req, state.acp_opts) do
                {:ok, %PromptResult{} = res} ->
                  handle_investigate_prompt_result(state, attempt, task, run, active_cfg, res)

                {:error, {:throttled, retry_after_ms, _err}} ->
                  handle_throttle!(state, attempt, task, run, retry_after_ms)

                {:error, :cancelled} ->
                  mark_attempt_cancelled!(repo, attempt, task)
                  {{:ok, :cancelled}, state}

                {:error, reason} ->
                  release_attempt_estimate!(repo, run.id, attempt, task)
                  fail_attempt!(repo, attempt, task, "acp_prompt_error", Redactor.redact(inspect(reason)))
                  {{:error, reason}, state}
              end

            {:blocked_mismatch, decision} ->
              {{:ok, {:effort_mismatch_blocked, decision}}, state}

            {:error, reason} ->
              release_attempt_estimate!(repo, run.id, attempt, task)
              fail_attempt!(repo, attempt, task, "acp_config_error", Redactor.redact(inspect(reason)))
              {{:error, reason}, state}
          end
        after
          _ = Client.stop_session(acp_pid, :normal, state.acp_opts)
        end

      {:error, reason} ->
        release_attempt_estimate!(repo, run.id, attempt, task)
        fail_attempt!(repo, attempt, task, "acp_start_failed", Redactor.redact(inspect(reason)))
        {{:error, reason}, state}
    end
  end

  defp configure_with_mismatch_handling(acp_pid, requested_planner, config_target, run, attempt, task, state) do
    case Client.configure_session(acp_pid, config_target, 10_000, state.acp_opts) do
      {:ok, active_cfg} ->
        {:ok, active_cfg}

      {:error, {:config_mismatch, %Mismatch{} = mismatch}} ->
        # Hard invariant: NEVER silently spend Opus on any capability/effort mismatch!
        case Policy.handle_effort_mismatch(requested_planner, mismatch, run.effort_fallback_policy) do
          {:downgrade, decision} ->
            record_effort_mismatch!(state.repo, run.id, decision.mismatch_payload, :downgraded, decision.badge)

            case Client.configure_session(acp_pid, decision.acp_target, 10_000, state.acp_opts) do
              {:ok, downgraded_cfg} -> {:ok, downgraded_cfg}
              {:error, err} -> {:error, err}
            end

          {:block_and_ask, decision} ->
            record_effort_mismatch!(state.repo, run.id, decision.mismatch_payload, :blocked, nil)
            release_attempt_estimate!(state.repo, run.id, attempt, task)
            mark_attempt_effort_mismatch_blocked!(state.repo, attempt, task, decision.message)
            {:blocked_mismatch, decision}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp handle_investigate_prompt_result(state, attempt, task, run, active_cfg, %PromptResult{} = res) do
    repo = state.repo
    settle_attempt_credits!(repo, run.id, attempt, task, active_cfg, res.usage)

    completion = extract_completion_payload(res, task)

    case RevisionEngine.record_task_completion(
           task.id,
           attempt.id,
           completion,
           repo: repo,
           dynamic_repo: state.dynamic_repo,
           actor: "worker:#{task.worker_profile}"
         ) do
      {:ok, :late_ignored, _att} ->
        {{:ok, :late_ignored}, state}

      {:ok, recorded} ->
        notify_scheduler_completion(state.scheduler_server)
        {{:ok, recorded}, state}

      {:error, reason} ->
        {{:error, reason}, state}
    end
  end

  # ---------------------------------------------------------------------------
  # 2. Edit (Dedicated Detached Worktree -> ACP Edit -> Git.Integrator)
  # ---------------------------------------------------------------------------

  defp execute_edit(state, attempt, task, run, project) do
    repo = state.repo

    cond do
      run.read_only_mode ->
        fail_attempt!(repo, attempt, task, "read_only_mode", "Edit task rejected on read-only run")
        {{:error, :read_only_review_run}, state}

      not task.requires_worktree ->
        fail_attempt!(repo, attempt, task, "missing_worktree_flag", "Edit task requires_worktree must be true")
        {{:error, :missing_worktree_flag}, state}

      true ->
        reserved_paths = load_reserved_paths(repo, task)
        mirror_path = resolve_mirror_path(project)

        case Worktree.create(mirror_path,
               task_kind: :edit,
               read_only_mode: run.read_only_mode,
               base_commit_sha: attempt.base_commit_sha,
               reserved_paths: reserved_paths,
               run_id: run.id,
               attempt_id: attempt.id,
               state_dir: state.state_dir
             ) do
          {:ok, wt} ->
            state = %{state | worktree_path: wt.worktree_path}
            update_attempt_worktree!(repo, attempt.id, wt.worktree_path)

            case run_edit_step(state, attempt, task, run, wt, reserved_paths) do
              {:ok, _edit_info} ->
                mark_task_awaiting_integration!(repo, task.id)

                integrator_opts =
                  state.integrator_opts
                  |> Keyword.put_new(:repo, repo)
                  |> maybe_put_kw(:dynamic_repo, state.dynamic_repo)

                case Integrator.integrate_attempt(attempt.id, integrator_opts) do
                  {:ok, result} ->
                    notify_scheduler_completion(state.scheduler_server)
                    {{:ok, result}, state}

                  {:error, reason} ->
                    {{:error, reason}, state}
                end

              {:error, {:throttled, retry_after_ms, _err}} ->
                _ = Worktree.remove(mirror_path, wt.worktree_path)
                handle_throttle!(state, attempt, task, run, retry_after_ms)

              {:error, reason} ->
                mark_edit_needs_reconciliation!(repo, attempt, task, Redactor.redact(inspect(reason)))
                {{:error, reason}, state}
            end

          {:error, reason} ->
            release_attempt_estimate!(repo, run.id, attempt, task)
            fail_attempt!(repo, attempt, task, "worktree_create_failed", Redactor.redact(inspect(reason)))
            {{:error, reason}, state}
        end
    end
  end

  defp run_edit_step(%{edit_hook: hook} = state, attempt, task, _run, wt, reserved_paths)
       when is_function(hook, 3) do
    hook.(wt.worktree_path, task, %{attempt: attempt, reserved_paths: reserved_paths, state: state})
  end

  defp run_edit_step(state, attempt, task, run, wt, reserved_paths) do
    spec = %SessionSpec{
      session_id: "edit_#{attempt.id}",
      run_id: run.id,
      task_id: task.id,
      attempt_id: attempt.id,
      cwd: wt.worktree_path,
      role: :edit,
      allow_workspace_write: true,
      metadata: %{reserved_paths: reserved_paths, task_logical_key: task.logical_key}
    }

    target = %ConfigTarget{model: "haiku_5_5", effort: "default"}

    case Client.start_session(spec, state.acp_opts) do
      {:ok, acp_pid, _caps} ->
        try do
          with {:ok, active_cfg} <- Client.configure_session(acp_pid, target, 10_000, state.acp_opts),
               {:ok, prompt_info} <-
                 BriefBuilder.build_haiku_assignment(%{
                   kind: "edit",
                   objective: task.objective,
                   deliverable: task.expected_deliverable,
                   commit_sha: attempt.base_commit_sha,
                   acceptance_criteria: decode_json_list(task.acceptance_criteria_json),
                   input_refs: decode_json_list(task.input_refs_json),
                   write_paths: reserved_paths
                 }),
               req = %PromptRequest{
                 turn_id: "edit_turn_#{attempt.id}",
                 prompt: prompt_info.text,
                 metadata: %{worktree_path: wt.worktree_path, reserved_paths: reserved_paths}
               },
               {:ok, %PromptResult{} = res} <- Client.send_prompt(acp_pid, req, state.acp_opts) do
            settle_attempt_credits!(state.repo, run.id, attempt, task, active_cfg, res.usage)
            maybe_apply_scripted_file_edits(wt.worktree_path, res.structured)
            {:ok, res}
          end
        after
          _ = Client.stop_session(acp_pid, :normal, state.acp_opts)
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  # Supports deterministic FakePeer edit scenarios returning %{"file_edits" => %{"path" => "content"}}
  defp maybe_apply_scripted_file_edits(worktree_path, %{"file_edits" => edits}) when is_map(edits) do
    Enum.each(edits, fn {rel_path, content} ->
      if is_binary(rel_path) and is_binary(content) do
        abs_path = Path.join(worktree_path, rel_path)
        File.mkdir_p!(Path.dirname(abs_path))
        File.write!(abs_path, content)
      end
    end)

    :ok
  end

  defp maybe_apply_scripted_file_edits(_wt, _structured), do: :ok

  # ---------------------------------------------------------------------------
  # 3. Reproduce, Verify & Publish (Cross-Worker Delegations)
  # ---------------------------------------------------------------------------

  defp execute_reproduce(state, attempt, task) do
    opts =
      state.runner_opts
      |> Keyword.put_new(:repo, state.repo)
      |> maybe_put_kw(:dynamic_repo, state.dynamic_repo)

    res = VerificationRunner.run_reproducer(task.id, attempt.id, opts)
    if match?({:ok, _}, res), do: notify_scheduler_completion(state.scheduler_server)
    {res, state}
  end

  defp execute_verify(state, attempt, task) do
    opts =
      state.runner_opts
      |> Keyword.put_new(:repo, state.repo)
      |> maybe_put_kw(:dynamic_repo, state.dynamic_repo)

    res = VerificationRunner.run_verification(task.id, attempt.id, opts)
    if match?({:ok, _}, res), do: notify_scheduler_completion(state.scheduler_server)
    {res, state}
  end

  defp execute_publish(state, attempt, task, run) do
    if run.read_only_mode do
      fail_attempt!(state.repo, attempt, task, "read_only_mode", "Publish task prohibited in read_only_mode")
      {{:error, :read_only_review_run}, state}
    else
      opts =
        state.publish_opts
        |> Keyword.put_new(:repo, state.repo)
        |> maybe_put_kw(:dynamic_repo, state.dynamic_repo)

      res = Publishing.publish_task_attempt(attempt.id, opts)
      if match?({:ok, _}, res), do: notify_scheduler_completion(state.scheduler_server)
      {res, state}
    end
  end

  # ---------------------------------------------------------------------------
  # Workdir & State Persistence Helpers
  # ---------------------------------------------------------------------------

  defp assert_investigate_readonly(%Task{requires_worktree: false, write_paths_json: "[]"}), do: :ok
  defp assert_investigate_readonly(_), do: {:error, :investigate_must_be_readonly}

  defp prepare_isolated_readonly_workdir(state, attempt, task, project) do
    dest = Path.join([state.state_dir, "snapshots", attempt.run_id, attempt.id])

    cond do
      public_research_task?(task) ->
        prepare_empty_readonly_dir(dest)

      is_binary(project.local_mirror_path) and File.exists?(Path.join(project.local_mirror_path, "HEAD")) ->
        case Mirror.export_readonly_snapshot(project.local_mirror_path, attempt.base_commit_sha, dest) do
          {:ok, %{path: path}} -> {:ok, path}
          {:error, _} -> prepare_empty_readonly_dir(dest)
        end

      true ->
        prepare_empty_readonly_dir(dest)
    end
  end

  defp prepare_empty_readonly_dir(dest) do
    _ = Mirror.cleanup_readonly_snapshot(dest)

    with :ok <- File.mkdir_p(dest),
         :ok <- File.chmod(dest, 0o500) do
      {:ok, dest}
    end
  end

  defp public_research_task?(%Task{permissions_json: json}) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, %{"public_research" => true}} -> true
      _ -> false
    end
  end

  defp public_research_task?(_), do: false

  defp target_for_task(%Task{worker_profile: "haiku_max_planner"}) do
    cfg = Policy.planner_config("haiku_max")
    {"haiku_max", cfg.acp_target}
  end

  defp target_for_task(%Task{worker_profile: profile}) when profile in ["opus_planner", "opus_reviewer"] do
    cfg = Policy.planner_config("opus_5_5")
    {"opus_5_5", cfg.acp_target}
  end

  defp target_for_task(_task) do
    cfg = Policy.planner_config("haiku_5_5")
    {"haiku_5_5", cfg.acp_target}
  end

  defp extract_completion_payload(%PromptResult{} = res, task) do
    structured = if is_map(res.structured), do: res.structured, else: %{}

    raw_status =
      (structured["result_status"] || structured["certainty"] || structured["status"] || "confirmed")
      |> to_string()
      |> String.downcase()

    result_status =
      cond do
        raw_status in ["unknown", "accepted_unknown", "unconfirmed", "unavailable"] -> "unknown"
        true -> "confirmed"
      end

    summary =
      structured["deliverable_summary"] ||
        structured["summary"] ||
        (if is_binary(res.text) and String.trim(res.text) != "", do: res.text, else: "Completed #{task.logical_key}")

    citations =
      case structured["citations"] do
        list when is_list(list) -> list
        _ ->
          if is_binary(structured["source_ref"]) do
            [
              %{
                "source_ref" => structured["source_ref"],
                "scope" => structured["scope"] || task.objective,
                "uncertainty" => structured["uncertainty_notes"] || structured["uncertainty"]
              }
            ]
          else
            []
          end
      end

    %{
      "result_status" => result_status,
      "deliverable_summary" => summary,
      "citations" => citations,
      "proposed_followups" => if(is_list(structured["proposed_followups"]), do: structured["proposed_followups"], else: [])
    }
  end

  defp handle_throttle!(state, attempt, task, run, retry_after_ms) do
    repo = state.repo
    notify_scheduler_throttle(state.scheduler_server, run.id, retry_after_ms)
    release_attempt_estimate!(repo, run.id, attempt, task)

    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())
    next_task_status = if task.attempt_count < task.max_attempts, do: "ready", else: "blocked"

    repo.transaction(
      fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'exited_error',
              outcome_status = 'failed',
              error_code = 'rate_limited',
              error_summary = ?1,
              finished_at = ?2
          WHERE id = ?3
          """,
          ["Provider rate limited (429; retry_after_ms=#{inspect(retry_after_ms)})", now_iso, attempt.id]
        )

        repo.query!(
          """
          UPDATE tasks
          SET status = ?1,
              active_attempt_id = NULL,
              updated_at = ?2
          WHERE id = ?3 AND active_attempt_id = ?4
          """,
          [next_task_status, now_iso, task.id, attempt.id]
        )

        if task.kind == "edit" do
          repo.query!(
            "UPDATE task_write_reservations SET is_active = 0, updated_at = ?1 WHERE task_id = ?2",
            [now_iso, task.id]
          )
        end
      end,
      mode: :immediate
    )

    {{:error, {:throttled, retry_after_ms}}, state}
  end

  defp load_context(repo, attempt_id) do
    case repo.get(TaskAttempt, attempt_id) do
      nil ->
        {:error, :attempt_not_found}

      %TaskAttempt{} = attempt ->
        task = repo.get!(Task, attempt.task_id)
        run = repo.get!(Run, attempt.run_id)
        project = repo.get!(Project, run.project_id)
        {:ok, %{attempt: attempt, task: task, run: run, project: project}}
    end
  end

  defp mark_attempt_running!(repo, attempt, task) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())
    pid_str = inspect(self())

    repo.transaction(
      fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'running',
              worker_pid = ?1,
              heartbeat_at = ?2
          WHERE id = ?3
          """,
          [pid_str, now_iso, attempt.id]
        )

        repo.query!(
          "UPDATE tasks SET status = 'running', updated_at = ?1 WHERE id = ?2 AND active_attempt_id = ?3",
          [now_iso, task.id, attempt.id]
        )
      end,
      mode: :immediate
    )
  end

  defp update_attempt_workdir!(repo, attempt_id, workdir) do
    repo.query!("UPDATE task_attempts SET isolated_workdir = ?1 WHERE id = ?2", [workdir, attempt_id])
  end

  defp update_attempt_worktree!(repo, attempt_id, wt_path) do
    repo.query!("UPDATE task_attempts SET worktree_path = ?1 WHERE id = ?2", [wt_path, attempt_id])
  end

  defp update_attempt_verified_effort!(repo, attempt_id, effort) do
    repo.query!("UPDATE task_attempts SET verified_effort = ?1 WHERE id = ?2", [effort, attempt_id])
  end

  defp mark_task_awaiting_integration!(repo, task_id) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

    repo.query!(
      "UPDATE tasks SET status = 'awaiting_integration', updated_at = ?1 WHERE id = ?2",
      [now_iso, task_id]
    )
  end

  defp mark_late_ignored!(repo, attempt, task) do
    now_utc = Validations.utc_now_usec()
    now_iso = Validations.iso8601_usec(now_utc)

    case repo.transaction(
           fn ->
             repo.query!(
               """
               UPDATE task_attempts
               SET outcome_status = 'late_ignored',
                   finished_at = COALESCE(finished_at, ?1)
               WHERE id = ?2
               """,
               [now_iso, attempt.id]
             )

             Events.append_event!(
               task.run_id,
               %{
                 event_type: "late_result_ignored",
                 entity_type: "task_attempt",
                 entity_id: attempt.id,
                 actor: "worker",
                 occurred_at: now_utc,
                 payload: %{task_id: task.id, attempt_id: attempt.id}
               },
               repo: repo
             )
           end,
           mode: :immediate
         ) do
      {:ok, ev} -> Events.broadcast_after_commit(ev)
      _ -> :ok
    end
  end

  defp record_effort_mismatch!(repo, run_id, mismatch_payload, action, badge) do
    now_utc = Validations.utc_now_usec()
    now_iso = Validations.iso8601_usec(now_utc)
    payload = Map.merge(mismatch_payload, %{"fallback_action" => to_string(action), "badge" => badge})
    json = payload |> Redactor.redact() |> Jason.encode!()

    case repo.transaction(
           fn ->
             repo.query!(
               "UPDATE runs SET effort_mismatch_json = ?1, updated_at = ?2 WHERE id = ?3",
               [json, now_iso, run_id]
             )

             Events.append_event!(
               run_id,
               %{
                 event_type: "effort_mismatch_detected",
                 entity_type: "run",
                 entity_id: run_id,
                 actor: "worker",
                 occurred_at: now_utc,
                 payload: payload
               },
               repo: repo
             )
           end,
           mode: :immediate
         ) do
      {:ok, ev} -> Events.broadcast_after_commit(ev)
      _ -> :ok
    end
  end

  defp mark_attempt_effort_mismatch_blocked!(repo, attempt, task, msg) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

    repo.transaction(
      fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'exited_error',
              outcome_status = 'awaiting_approval',
              error_code = 'effort_mismatch',
              error_summary = ?1,
              finished_at = ?2
          WHERE id = ?3
          """,
          [Redactor.redact(msg), now_iso, attempt.id]
        )

        repo.query!(
          """
          UPDATE tasks
          SET status = 'awaiting_approval',
              active_attempt_id = NULL,
              updated_at = ?1
          WHERE id = ?2 AND active_attempt_id = ?3
          """,
          [now_iso, task.id, attempt.id]
        )
      end,
      mode: :immediate
    )
  end

  defp mark_attempt_cancelled!(repo, attempt, task) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

    repo.transaction(
      fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'cancelled',
              outcome_status = CASE WHEN superseded_at IS NOT NULL THEN 'superseded' ELSE 'failed' END,
              finished_at = ?1
          WHERE id = ?2
          """,
          [now_iso, attempt.id]
        )

        repo.query!(
          """
          UPDATE tasks
          SET active_attempt_id = NULL,
              updated_at = ?1
          WHERE id = ?2 AND active_attempt_id = ?3
          """,
          [now_iso, task.id, attempt.id]
        )
      end,
      mode: :immediate
    )
  end

  defp mark_edit_needs_reconciliation!(repo, attempt, task, msg) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())

    repo.transaction(
      fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'exited_error',
              outcome_status = 'needs_reconciliation',
              reconciliation_status = 'pending',
              error_code = 'edit_execution_failed',
              error_summary = ?1,
              finished_at = ?2
          WHERE id = ?3
          """,
          [msg, now_iso, attempt.id]
        )

        repo.query!(
          "UPDATE tasks SET updated_at = ?1 WHERE id = ?2",
          [now_iso, task.id]
        )
      end,
      mode: :immediate
    )
  end

  defp fail_attempt!(repo, attempt, task, code, summary) do
    now_iso = Validations.iso8601_usec(Validations.utc_now_usec())
    next_status = if task.attempt_count < task.max_attempts, do: "ready", else: "failed"

    repo.transaction(
      fn ->
        repo.query!(
          """
          UPDATE task_attempts
          SET process_status = 'exited_error',
              outcome_status = 'failed',
              error_code = ?1,
              error_summary = ?2,
              finished_at = ?3
          WHERE id = ?4
          """,
          [code, Redactor.redact(summary), now_iso, attempt.id]
        )

        repo.query!(
          """
          UPDATE tasks
          SET status = ?1,
              active_attempt_id = NULL,
              updated_at = ?2
          WHERE id = ?3 AND active_attempt_id = ?4
          """,
          [next_status, now_iso, task.id, attempt.id]
        )

        if task.kind == "edit" do
          repo.query!(
            "UPDATE task_write_reservations SET is_active = 0, updated_at = ?1 WHERE task_id = ?2",
            [now_iso, task.id]
          )
        end
      end,
      mode: :immediate
    )
  end

  defp settle_attempt_credits!(repo, run_id, attempt, task, active_cfg, usage) do
    model_id = normalize_credit_model(active_cfg.model, task.worker_profile)
    effort = active_cfg.effort || "default"

    attrs =
      case usage do
        %{metering_status: :reported, reported_credits_micros: micros} = u when is_integer(micros) ->
          %{
            model_id: model_id,
            effort_level: effort,
            task_id: task.id,
            attempt_id: attempt.id,
            reported_credits_micros: micros,
            provider_usage_id: u.provider_usage_id,
            metering_delayed: false
          }

        _ ->
          %{
            model_id: model_id,
            effort_level: effort,
            task_id: task.id,
            attempt_id: attempt.id,
            reported_credits_micros: nil,
            metering_delayed: true
          }
      end

    _ = Budget.settle_reported_credits(run_id, attrs, repo: repo)
    :ok
  end

  defp release_attempt_estimate!(repo, run_id, attempt, task) do
    if (attempt.estimated_credits_micros || 0) > 0 do
      _ =
        Budget.settle_reported_credits(
          run_id,
          %{
            model_id: normalize_credit_model(attempt.model_id, task.worker_profile),
            effort_level: attempt.requested_effort || "default",
            task_id: task.id,
            attempt_id: attempt.id,
            reported_credits_micros: 0,
            release_estimate_micros: attempt.estimated_credits_micros,
            metering_delayed: false
          },
          repo: repo
        )
    end

    :ok
  end

  defp normalize_credit_model("haiku_max", _profile), do: "haiku_max"
  defp normalize_credit_model("opus_5_5", _profile), do: "opus_5_5"
  defp normalize_credit_model(_m, "haiku_max_planner"), do: "haiku_max"
  defp normalize_credit_model(_m, p) when p in ["opus_planner", "opus_reviewer"], do: "opus_5_5"
  defp normalize_credit_model(_, _), do: "haiku_5_5"

  defp load_reserved_paths(repo, task) do
    rows =
      TaskWriteReservation
      |> where([r], r.task_id == ^task.id)
      |> select([r], r.path_norm)
      |> repo.all()

    if rows != [], do: rows, else: decode_json_list(task.write_paths_json)
  end

  defp resolve_mirror_path(%Project{local_mirror_path: path}) when is_binary(path) and path != "", do: path

  defp resolve_mirror_path(%Project{id: id, repo_url: repo_url}) do
    case Mirror.mirror_path(id) do
      {:ok, path} ->
        if File.exists?(Path.join(path, "HEAD")) do
          path
        else
          case Mirror.ensure_mirror(repo_url, path) do
            {:ok, ensured} -> ensured
            _ -> repo_url
          end
        end

      _ ->
        repo_url
    end
  end

  defp notify_scheduler_completion(server) do
    if server_alive?(server) do
      try do
        Scheduler.report_completion(server)
      catch
        _, _ -> :ok
      end
    end

    :ok
  end

  defp notify_scheduler_throttle(server, run_id, retry_after_ms) do
    if server_alive?(server) do
      try do
        Scheduler.report_throttle(server, run_id: run_id, retry_after_ms: retry_after_ms)
      catch
        _, _ -> :ok
      end
    end

    :ok
  end

  defp notify_completion(state, outcome) do
    msg = {:worker_finished, state.attempt_id, outcome}

    if is_pid(state.notify_pid) and Process.alive?(state.notify_pid) do
      send(state.notify_pid, msg)
    end

    if is_binary(state.run_id) and Process.whereis(Beam.RunRegistry) != nil do
      case Registry.lookup(Beam.RunRegistry, {:run, state.run_id}) do
        [{run_pid, _}] when run_pid != state.notify_pid -> send(run_pid, msg)
        _ -> :ok
      end
    end

    :ok
  end

  defp server_alive?(pid) when is_pid(pid), do: Process.alive?(pid)
  defp server_alive?(name) when is_atom(name), do: Process.whereis(name) != nil
  defp server_alive?(_), do: false

  defp decode_json_list(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> list
      _ -> []
    end
  end

  defp decode_json_list(_), do: []

  defp maybe_put_kw(kw, _k, nil), do: kw
  defp maybe_put_kw(kw, k, v), do: Keyword.put(kw, k, v)
end
