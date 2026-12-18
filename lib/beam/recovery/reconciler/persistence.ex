defmodule Beam.Recovery.Reconciler.Persistence do
  @moduledoc false

  import Ecto.Query
  alias Beam.Budget
  alias Beam.Redactor
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.Task
  alias Beam.Schemas.TaskAttempt
  alias Beam.Schemas.Validations
  @max_diff_bytes 262_144

  # ---------------------------------------------------------------------------
  # Full & Per-Run Reconciliation
  # ---------------------------------------------------------------------------

  def safe_release_attempt_holds_in_tx!(repo, run_id, attempt_id, now_utc) do
    if Code.ensure_loaded?(Budget) and
         function_exported?(Budget, :release_attempt_estimate_holds, 4) do
      _ = Budget.release_attempt_estimate_holds(repo, run_id, attempt_id, now_utc: now_utc)
    else
      if Code.ensure_loaded?(Budget) and
           function_exported?(Budget, :release_attempt_estimate_holds, 3) do
        _ = Budget.release_attempt_estimate_holds(repo, run_id, attempt_id)
      end
    end

    :ok
  end

  def decode_json_map(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  def decode_json_map(_), do: %{}

  # ---------------------------------------------------------------------------
  # Utility Helpers
  # ---------------------------------------------------------------------------

  def clear_write_reservations_and_locks_in_tx!(repo, task_id, attempt_id, now_iso) do
    repo.query!(
      """
      UPDATE task_write_reservations
      SET is_active = 0,
          updated_at = ?1
      WHERE task_id = ?2
      """,
      [now_iso, task_id]
    )

    repo.query!(
      """
      UPDATE resource_locks
      SET owner_run_id = NULL,
          owner_task_id = NULL,
          owner_attempt_id = NULL,
          owner_token = NULL,
          acquired_at = NULL,
          lease_expires_at = NULL
      WHERE lock_name IN ('sandbox_slot', 'git_integration_slot')
        AND owner_attempt_id = ?1
      """,
      [attempt_id]
    )

    :ok
  end

  def write_dirty_diff_artifact!(run_id, attempt_id, dirty_info, opts) do
    raw = Map.get(dirty_info, :content, "") || ""
    capped = Redactor.redact_and_truncate(raw, @max_diff_bytes)

    artifacts_root =
      Keyword.get(opts, :artifacts_dir) ||
        Path.join(
          Application.get_env(:beam, :data_dir) || Path.join(System.tmp_dir!(), "beam_data"),
          "artifacts"
        )

    dir = Path.join(artifacts_root, run_id)
    File.mkdir_p!(dir)
    path = Path.join(dir, "crashed_attempt_#{attempt_id}_#{Validations.uuid7()}.patch")
    File.write!(path, capped.content)

    %{
      storage_path: path,
      sha256_digest: Validations.sha256_hex(capped.content),
      byte_size: capped.byte_size,
      was_truncated: capped.was_truncated or Map.get(dirty_info, :was_truncated, false)
    }
  end

  def worker_alive?(nil, _opts), do: false

  def worker_alive?(attempt_id, opts) when is_binary(attempt_id) do
    if Keyword.get(opts, :ignore_registry, false) do
      false
    else
      registry = Keyword.get(opts, :registry, Beam.RunRegistry)

      if Process.whereis(registry) do
        case Registry.lookup(registry, {:worker, attempt_id}) do
          [{pid, _val} | _] when is_pid(pid) -> Process.alive?(pid)
          _ -> false
        end
      else
        false
      end
    end
  end

  def load_attempt_context(repo, attempt_id) do
    with %TaskAttempt{} = attempt <- repo.get(TaskAttempt, attempt_id),
         %Task{} = task <- repo.get(Task, attempt.task_id),
         %Run{} = run <- repo.get(Run, attempt.run_id),
         %Project{} = project <- repo.get(Project, run.project_id) do
      {:ok, attempt, task, run, project}
    else
      nil -> {:error, :attempt_not_found}
    end
  end

  def maybe_filter_run(query, nil), do: query

  def maybe_filter_run(query, run_id) when is_binary(run_id),
    do: where(query, [x], x.run_id == ^run_id)

  def maybe_put_kw(kw, _key, nil), do: kw

  def maybe_put_kw(kw, key, val), do: Keyword.put(kw, key, val)

  def run_in_immediate_tx(repo, fun) do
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

  def with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  def with_optional_dynamic_repo(repo, dynamic_pid, fun) do
    prev = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(prev)
    end
  end
end
