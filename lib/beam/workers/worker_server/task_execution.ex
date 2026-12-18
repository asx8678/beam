defmodule Beam.Workers.WorkerServer.TaskExecution do
  @moduledoc false
  alias Beam.Workers.WorkerServer.Attempts
  alias Beam.Workers.WorkerServer.Notifications
  alias Beam.Publishing
  alias Beam.ACP.Client.PromptResult
  alias Beam.Git.Mirror
  alias Beam.Routing.Policy
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations
  alias Beam.Verification.Runner, as: VerificationRunner

  def execute_reproduce(state, attempt, task) do
    opts =
      state.runner_opts
      |> Keyword.put_new(:repo, state.repo)
      |> Notifications.maybe_put_kw(:dynamic_repo, state.dynamic_repo)

    res = VerificationRunner.run_reproducer(task.id, attempt.id, opts)

    if match?({:ok, _}, res),
      do: Notifications.notify_scheduler_completion(state.scheduler_server)

    res
  end

  def execute_verify(state, attempt, task) do
    opts =
      state.runner_opts
      |> Keyword.put_new(:repo, state.repo)
      |> Notifications.maybe_put_kw(:dynamic_repo, state.dynamic_repo)

    res = VerificationRunner.run_verification(task.id, attempt.id, opts)

    if match?({:ok, _}, res),
      do: Notifications.notify_scheduler_completion(state.scheduler_server)

    res
  end

  def execute_publish(state, attempt, task, run) do
    if run.read_only_mode do
      Attempts.release_attempt_estimate!(state.repo, run.id, attempt)

      Attempts.fail_attempt!(
        state.repo,
        attempt,
        task,
        "read_only_mode",
        "Publish task prohibited in read_only_mode"
      )

      {:error, :read_only_review_run}
    else
      opts =
        state.publish_opts
        |> Keyword.put_new(:repo, state.repo)
        |> Notifications.maybe_put_kw(:dynamic_repo, state.dynamic_repo)

      res = Publishing.publish_task_attempt(attempt.id, opts)

      if match?({:ok, _}, res),
        do: Notifications.notify_scheduler_completion(state.scheduler_server)

      res
    end
  end

  # ---------------------------------------------------------------------------
  # Workdir & State Persistence Helpers
  # ---------------------------------------------------------------------------

  def assert_investigate_readonly(%Task{requires_worktree: false, write_paths_json: "[]"}),
    do: :ok

  def assert_investigate_readonly(_), do: {:error, :investigate_must_be_readonly}

  def prepare_isolated_readonly_workdir(state, attempt, task, project) do
    dest = Path.join([state.state_dir, "snapshots", attempt.run_id, attempt.id])

    cond do
      public_research_task?(task) ->
        prepare_empty_readonly_dir(dest)

      is_binary(project.local_mirror_path) and
          File.exists?(Path.join(project.local_mirror_path, "HEAD")) ->
        case Mirror.export_readonly_snapshot(
               project.local_mirror_path,
               attempt.base_commit_sha,
               dest
             ) do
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

  def public_research_task?(%Task{permissions_json: json}) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, %{"public_research" => true}} -> true
      _ -> false
    end
  end

  def public_research_task?(_), do: false

  def target_for_task(%Task{worker_profile: "haiku_max_planner"}) do
    cfg = Policy.planner_config("haiku_max")
    {"haiku_max", cfg.acp_target}
  end

  def target_for_task(%Task{worker_profile: profile})
      when profile in ["opus_planner", "opus_reviewer"] do
    cfg = Policy.planner_config("opus_5_5")
    {"opus_5_5", cfg.acp_target}
  end

  def target_for_task(_task) do
    cfg = Policy.planner_config("haiku_5_5")
    {"haiku_5_5", cfg.acp_target}
  end

  def extract_completion_payload(%PromptResult{} = res, task) do
    structured = if is_map(res.structured), do: res.structured, else: %{}

    raw_status =
      (structured["result_status"] || structured["certainty"] || structured["status"] ||
         "confirmed")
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
        if(is_binary(res.text) and String.trim(res.text) != "",
          do: res.text,
          else: "Completed #{task.logical_key}"
        )

    citations =
      case structured["citations"] do
        list when is_list(list) ->
          list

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
      "proposed_followups" =>
        if(is_list(structured["proposed_followups"]),
          do: structured["proposed_followups"],
          else: []
        )
    }
  end

  def handle_throttle!(state, attempt, task, run, retry_after_ms) do
    repo = state.repo

    Notifications.notify_scheduler_throttle(
      state.scheduler_server,
      run.id,
      retry_after_ms
    )

    Attempts.release_attempt_estimate!(repo, run.id, attempt)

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
          [
            "Provider rate limited (429; retry_after_ms=#{inspect(retry_after_ms)})",
            now_iso,
            attempt.id
          ]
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

    {:error, {:throttled, retry_after_ms}}
  end

  def load_context(repo, attempt_id) do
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
end
