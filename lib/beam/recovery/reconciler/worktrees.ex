defmodule Beam.Recovery.Reconciler.Worktrees do
  @moduledoc false
  alias Beam.Recovery.Reconciler.Persistence
  alias Beam.Auth.LocalSession
  alias Beam.Git.Worktree
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  alias Beam.Schemas.TaskAttempt
  @terminal_attempt_outcomes ~w(completed_valid failed cancelled superseded late_ignored)

  def sweep_orphaned_worktrees(repo, run_id_or_nil, opts) do
    state_dir =
      Keyword.get(opts, :state_dir) ||
        Application.get_env(:beam, :state_dir) ||
        LocalSession.state_dir()

    worktrees_root = Path.join(state_dir, "worktrees")
    cli_opts = Keyword.take(opts, [:git_bin, :timeout_ms, :env])

    if is_binary(worktrees_root) and File.dir?(worktrees_root) do
      run_ids =
        if is_binary(run_id_or_nil) do
          if File.dir?(Path.join(worktrees_root, run_id_or_nil)), do: [run_id_or_nil], else: []
        else
          case File.ls(worktrees_root) do
            {:ok, entries} ->
              Enum.filter(entries, fn name ->
                name not in [".", ".."] and
                  match?(
                    {:ok, %File.Stat{type: :directory}},
                    File.lstat(Path.join(worktrees_root, name))
                  )
              end)

            _ ->
              []
          end
        end

      Enum.flat_map(run_ids, fn run_id ->
        run_dir = Path.join(worktrees_root, run_id)
        swept = sweep_run_worktree_dir(repo, run_id, run_dir, cli_opts, opts)
        _ = File.rmdir(run_dir)
        swept
      end)
    else
      []
    end
  rescue
    _ -> []
  end

  defp sweep_run_worktree_dir(repo, run_id, run_dir, cli_opts, opts) do
    case File.ls(run_dir) do
      {:ok, attempt_dirs} ->
        mirror_path = resolve_mirror_path_for_run(repo, run_id, opts)

        Enum.reduce(attempt_dirs, [], fn attempt_id, acc ->
          wt_path = Path.join(run_dir, attempt_id)

          with true <- attempt_id not in [".", ".."],
               {:ok, %File.Stat{type: :directory}} <- File.lstat(wt_path),
               false <- Persistence.worker_alive?(attempt_id, opts),
               %TaskAttempt{run_id: ^run_id, outcome_status: outcome} <-
                 repo.get(TaskAttempt, attempt_id),
               true <- outcome in @terminal_attempt_outcomes do
            if is_binary(mirror_path) and File.exists?(Path.join(mirror_path, "HEAD")) do
              _ = Worktree.remove(mirror_path, wt_path, cli_opts)
            else
              _ = File.rm_rf(wt_path)
            end

            [wt_path | acc]
          else
            _ -> acc
          end
        end)
        |> Enum.reverse()

      _ ->
        []
    end
  end

  defp resolve_mirror_path_for_run(repo, run_id, opts) do
    Keyword.get(opts, :mirror_path) ||
      case repo.get(Run, run_id) do
        %Run{project_id: proj_id} ->
          case repo.get(Project, proj_id) do
            %Project{local_mirror_path: path} -> path
            _ -> nil
          end

        _ ->
          nil
      end
  end
end
