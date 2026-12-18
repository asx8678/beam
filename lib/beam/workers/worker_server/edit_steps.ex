defmodule Beam.Workers.WorkerServer.EditSteps do
  @moduledoc false
  alias Beam.Workers.WorkerServer.Attempts
  alias Beam.Workers.WorkerServer.Execution
  alias Beam.Workers.WorkerServer.Lifecycle
  alias Beam.Workers.WorkerServer.Notifications
  alias Beam.ACP.BriefBuilder
  alias Beam.ACP.Client
  alias Beam.ACP.Client.ConfigTarget
  alias Beam.ACP.Client.PromptRequest
  alias Beam.ACP.Client.PromptResult
  alias Beam.ACP.Client.SessionSpec
  alias Beam.Schemas.Validations

  def run_edit_step(
        _worker_pid,
        %{edit_hook: hook} = state,
        attempt,
        task,
        _run,
        wt,
        reserved_paths
      )
      when is_function(hook, 3) do
    case hook.(wt.worktree_path, task, %{
           attempt: attempt,
           reserved_paths: reserved_paths,
           state: state
         }) do
      {:file_edits, edits} when is_map(edits) ->
        apply_test_contained_file_edits(wt.worktree_path, reserved_paths, edits)

      other ->
        other
    end
  end

  def run_edit_step(worker_pid, state, attempt, task, run, wt, reserved_paths) do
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
        Lifecycle.report_progress(worker_pid, %{acp_pid: acp_pid})

        try do
          case Execution.configure_with_mismatch_handling(
                 acp_pid,
                 "haiku_5_5",
                 target,
                 run,
                 attempt,
                 task,
                 state
               ) do
            {:ok, active_cfg} ->
              Attempts.update_attempt_verified_effort!(
                state.repo,
                attempt.id,
                active_cfg.effort
              )

              with {:ok, prompt_info} <-
                     BriefBuilder.build_haiku_assignment(%{
                       kind: "edit",
                       objective: task.objective,
                       deliverable: task.expected_deliverable,
                       commit_sha: attempt.base_commit_sha,
                       acceptance_criteria:
                         Notifications.decode_json_list(task.acceptance_criteria_json),
                       input_refs: Notifications.decode_json_list(task.input_refs_json),
                       write_paths: reserved_paths
                     }) do
                turn_id = "edit_turn_#{attempt.id}"

                Lifecycle.report_progress(worker_pid, %{
                  current_turn_id: turn_id
                })

                req = %PromptRequest{
                  turn_id: turn_id,
                  prompt: prompt_info.text,
                  metadata: %{worktree_path: wt.worktree_path, reserved_paths: reserved_paths}
                }

                # NOTE: Production WorkerServer NEVER writes host files from res.structured["file_edits"].
                # Real Kiro ACP edits files inside the worktree; FakePeer handles scripted test edits
                # internally with canonical containment.
                case Client.send_prompt(acp_pid, req, state.acp_opts) do
                  {:ok, %PromptResult{} = res} ->
                    Attempts.settle_attempt_credits!(
                      state.repo,
                      run.id,
                      attempt,
                      task,
                      active_cfg,
                      res.usage
                    )

                    {:ok, res}

                  {:error, reason} ->
                    {:error, reason}
                end
              end

            {:blocked_mismatch, decision} ->
              {:blocked_mismatch, decision}

            {:error, reason} ->
              {:error, reason}
          end
        after
          _ =
            Lifecycle.safe_acp_call(fn ->
              Client.stop_session(acp_pid, :normal, state.acp_opts)
            end)

          Lifecycle.report_progress(worker_pid, %{
            acp_pid: nil,
            current_turn_id: nil
          })
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  # Strict canonical containment helper used ONLY by explicit :edit_hook returning {:file_edits, map}

  defp apply_test_contained_file_edits(worktree_path, reserved_paths, edits) do
    with {:ok, real_root} <- canonical_dir(worktree_path) do
      Enum.reduce_while(edits, {:ok, :applied}, fn {rel_path, content}, acc ->
        with {:ok, norm} <- Validations.normalize_posix_path(rel_path),
             true <-
               path_allowed_by_reservations?(norm, reserved_paths) ||
                 {:error, {:path_outside_reservations, rel_path}},
             :ok <- ensure_no_symlink_in_chain(real_root, norm) do
          abs_path = Path.join(real_root, norm)

          if is_binary(content) do
            File.mkdir_p!(Path.dirname(abs_path))
            File.write!(abs_path, content)
            {:cont, acc}
          else
            {:halt, {:error, {:invalid_edit_content, rel_path}}}
          end
        else
          {:error, reason} -> {:halt, {:error, reason}}
        end
      end)
    end
  end

  defp canonical_dir(dir) do
    if File.dir?(dir) do
      {:ok, resolve_real_path(Path.expand(dir))}
    else
      {:error, :worktree_not_found}
    end
  end

  defp resolve_real_path(path) do
    case File.read_link(path) do
      {:ok, target} ->
        expanded =
          if Path.type(target) == :absolute do
            target
          else
            Path.expand(target, Path.dirname(path))
          end

        resolve_real_path(expanded)

      {:error, _} ->
        parent = Path.dirname(path)

        if parent == path do
          path
        else
          Path.join(resolve_real_path(parent), Path.basename(path))
        end
    end
  end

  defp path_allowed_by_reservations?(_norm, []), do: false

  defp path_allowed_by_reservations?(norm, reserved_paths) do
    Enum.any?(reserved_paths, fn r ->
      r == "." or norm == r or String.starts_with?(norm, r <> "/")
    end)
  end

  defp ensure_no_symlink_in_chain(root, norm) do
    segments = String.split(norm, "/", trim: true)

    Enum.reduce_while(segments, {:ok, root}, fn seg, {:ok, cur} ->
      next = Path.join(cur, seg)

      case File.lstat(next) do
        {:ok, %File.Stat{type: :symlink}} ->
          {:halt, {:error, {:symlink_not_allowed, norm}}}

        {:ok, _stat} ->
          {:cont, {:ok, next}}

        {:error, :enoent} ->
          {:cont, {:ok, next}}

        {:error, reason} ->
          {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, _} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end
end
