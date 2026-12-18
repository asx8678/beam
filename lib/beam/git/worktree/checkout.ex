defmodule Beam.Git.Worktree.Checkout do
  @moduledoc false
  alias Beam.Git.Worktree.Changes
  alias Beam.Git.CLI
  alias Beam.Git.Mirror
  alias Beam.Redactor
  @default_dirty_diff_max_bytes 262_144

  def worktree_path(state_dir, run_id, attempt_id)
      when is_binary(state_dir) and state_dir != "" and is_binary(run_id) and
             is_binary(attempt_id) do
    cond do
      not Changes.valid_segment?(run_id) -> {:error, :invalid_run_id}
      not Changes.valid_segment?(attempt_id) -> {:error, :invalid_attempt_id}
      true -> {:ok, Path.join([state_dir, "worktrees", run_id, attempt_id])}
    end
  end

  def normalize_path(raw) when is_binary(raw) do
    trimmed = String.trim(raw)

    cond do
      trimmed == "" ->
        {:error, :empty_path}

      String.contains?(trimmed, "\0") ->
        {:error, :null_byte_in_path}

      String.starts_with?(trimmed, "/") or String.starts_with?(trimmed, "\\") ->
        {:error, :absolute_path_not_allowed}

      true ->
        segments =
          trimmed
          |> String.replace("\\", "/")
          |> String.split("/", trim: true)
          |> Enum.reject(&(&1 == "."))

        cond do
          ".." in segments ->
            {:error, :path_traversal_not_allowed}

          segments == [] ->
            {:ok, "."}

          Enum.any?(segments, &Changes.git_control_segment?/1) ->
            {:error, :git_control_path_not_allowed}

          true ->
            {:ok, Enum.join(segments, "/")}
        end
    end
  end

  def normalize_path(_), do: {:error, :invalid_path}

  def path_within_reserved?(rel_path, normalized_reserved)
      when is_binary(rel_path) and is_list(normalized_reserved) do
    case normalize_path(rel_path) do
      {:ok, norm} ->
        Enum.any?(normalized_reserved, fn
          "." -> true
          res -> norm == res or String.starts_with?(norm, res <> "/")
        end)

      {:error, _} ->
        false
    end
  end

  # ---------------------------------------------------------------------------
  # Conditional Worktree Creation
  # ---------------------------------------------------------------------------

  def create(mirror_path, opts) when is_binary(mirror_path) and is_list(opts) do
    task_kind = Keyword.get(opts, :task_kind)
    base_sha = Keyword.get(opts, :base_commit_sha)
    raw_reserved = Keyword.get(opts, :reserved_paths, [])

    with :ok <- Mirror.enforce_writable(opts),
         :ok <- Changes.ensure_edit_task(task_kind),
         {:ok, normalized_reserved} <-
           Changes.normalize_reserved_paths(raw_reserved),
         :ok <- Changes.ensure_valid_sha(base_sha),
         {:ok, wt_path} <- Changes.resolve_worktree_path(opts),
         :ok <- File.mkdir_p(Path.dirname(wt_path)),
         run_opts =
           Keyword.merge(Changes.cli_opts(opts), bare: true, read_only: false),
         {:ok, _} <-
           CLI.run_in_repo(
             mirror_path,
             ["worktree", "add", "--detach", wt_path, base_sha],
             run_opts
           ) do
      {:ok,
       %{
         worktree_path: wt_path,
         base_commit_sha: base_sha,
         reserved_paths: normalized_reserved
       }}
    end
  end

  # ---------------------------------------------------------------------------
  # Path-Reservation Compliance & Symlink-Escape Verification
  # ---------------------------------------------------------------------------

  def verify_head_matches_base(worktree_path, expected_base_sha, opts \\ [])
      when is_binary(worktree_path) and is_binary(expected_base_sha) do
    run_opts =
      Keyword.merge(Changes.cli_opts(opts), bare: false, read_only: true)

    with :ok <- Changes.ensure_valid_sha(expected_base_sha),
         {:ok, head_out} <-
           CLI.run_in_repo(worktree_path, ["rev-parse", "--verify", "HEAD^{commit}"], run_opts) do
      actual_head = String.trim(head_out)

      if actual_head == expected_base_sha do
        :ok
      else
        {:error,
         {:head_commit_mismatch,
          %{expected_base_sha: expected_base_sha, actual_head_sha: actual_head}}}
      end
    end
  end

  def validate_changes(worktree_path, base_commit_sha, reserved_paths, opts \\ [])
      when is_binary(worktree_path) and is_binary(base_commit_sha) and is_list(reserved_paths) do
    run_opts =
      Keyword.merge(Changes.cli_opts(opts), bare: false, read_only: true)

    with {:ok, norm_reserved} <-
           Changes.normalize_reserved_paths(reserved_paths),
         :ok <- Changes.ensure_valid_sha(base_commit_sha),
         :ok <- verify_head_matches_base(worktree_path, base_commit_sha, opts),
         {:ok, real_root} <-
           Changes.canonical_realpath_strict(Path.expand(worktree_path)),
         {:ok, status_raw} <-
           CLI.run_in_repo(worktree_path, ["status", "--porcelain=v1", "-z", "-uall"], run_opts),
         {:ok, diff_raw} <-
           CLI.run_in_repo(
             worktree_path,
             ["diff", "--name-status", "-z", base_commit_sha],
             run_opts
           ) do
      status_paths = Changes.parse_porcelain_z(status_raw)
      diff_paths = Changes.parse_diff_name_status_z(diff_raw)

      changed_paths =
        (status_paths ++ diff_paths)
        |> Enum.uniq()
        |> Enum.sort()

      {control_violations, out_of_bounds} =
        Enum.reduce(changed_paths, {[], []}, fn path, {ctrl_acc, oob_acc} ->
          cond do
            Changes.git_control_path?(path) ->
              {[path | ctrl_acc], oob_acc}

            not path_within_reserved?(path, norm_reserved) ->
              {ctrl_acc, [path | oob_acc]}

            true ->
              {ctrl_acc, oob_acc}
          end
        end)

      symlink_escapes =
        Changes.detect_symlink_escapes(real_root, changed_paths, norm_reserved)

      if control_violations == [] and out_of_bounds == [] and symlink_escapes == [] do
        {:ok, %{changed_paths: changed_paths, reserved_paths: norm_reserved}}
      else
        diff_summary =
          case capture_dirty_diff(worktree_path, Keyword.put(opts, :max_bytes, 16_384)) do
            {:ok, info} -> info.content
            _ -> ""
          end

        {:error,
         {:path_reservation_violation,
          %{
            out_of_bounds: Enum.reverse(out_of_bounds),
            control_file_violations: Enum.reverse(control_violations),
            symlink_escapes: symlink_escapes,
            changed_paths: changed_paths,
            reserved_paths: norm_reserved,
            diff_summary: diff_summary
          }}}
      end
    end
  end

  def commit_verified_changes(worktree_path, base_commit_sha, reserved_paths, opts \\ []) do
    with {:ok, %{changed_paths: changed_paths}} <-
           validate_changes(worktree_path, base_commit_sha, reserved_paths, opts) do
      if changed_paths == [] do
        {:error, :no_changes}
      else
        message = Changes.build_commit_message(opts)

        author_env = [
          {"GIT_AUTHOR_NAME", Keyword.get(opts, :author_name, "Beam Worker")},
          {"GIT_AUTHOR_EMAIL", Keyword.get(opts, :author_email, "worker@beam.local")},
          {"GIT_COMMITTER_NAME", Keyword.get(opts, :committer_name, "Beam Integrator")},
          {"GIT_COMMITTER_EMAIL", Keyword.get(opts, :committer_email, "integrator@beam.local")}
        ]

        run_opts =
          opts
          |> Changes.cli_opts()
          |> Keyword.merge(bare: false, read_only: false, env: author_env)

        with {:ok, _} <- CLI.run_in_repo(worktree_path, ["add", "--all"], run_opts),
             {:ok, _} <- CLI.run_in_repo(worktree_path, ["commit", "-m", message], run_opts),
             {:ok, head_out} <-
               CLI.run_in_repo(
                 worktree_path,
                 ["rev-parse", "--verify", "HEAD^{commit}"],
                 run_opts
               ) do
          sha = String.trim(head_out)

          if CLI.valid_commit_sha?(sha),
            do: {:ok, sha},
            else: {:error, {:invalid_commit_sha, sha}}
        end
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Bounded Redacted Dirty-Diff Capture (Crash Recovery)
  # ---------------------------------------------------------------------------

  def capture_dirty_diff(worktree_path, opts \\ []) when is_binary(worktree_path) do
    max_bytes = Keyword.get(opts, :max_bytes, @default_dirty_diff_max_bytes)

    if not File.dir?(worktree_path) do
      {:error, :worktree_not_found}
    else
      run_opts =
        Keyword.merge(Changes.cli_opts(opts), bare: false, read_only: true)

      has_lock = Changes.has_index_lock?(worktree_path, run_opts)

      status_z =
        case CLI.run_in_repo(worktree_path, ["status", "--porcelain=v1", "-z", "-uall"], run_opts) do
          {:ok, out} -> out
          _ -> ""
        end

      dirty_files =
        Changes.parse_porcelain_z(status_z) |> Enum.uniq() |> Enum.sort()

      status_text =
        case CLI.run_in_repo(worktree_path, ["status", "--porcelain=v1", "-uall"], run_opts) do
          {:ok, out} -> out
          _ -> ""
        end

      diff_text =
        case CLI.run_in_repo(worktree_path, ["diff", "HEAD"], run_opts) do
          {:ok, out} -> out
          _ -> ""
        end

      untracked_excerpts =
        Changes.build_untracked_excerpts(worktree_path, status_text)

      combined =
        [
          "=== GIT STATUS ===",
          String.trim_trailing(status_text),
          "=== GIT DIFF HEAD ===",
          String.trim_trailing(diff_text),
          untracked_excerpts
        ]
        |> Enum.reject(&(&1 == ""))
        |> Enum.join("\n\n")

      capped = Redactor.redact_and_truncate(combined, max_bytes)

      {:ok,
       %{
         content: capped.content,
         was_truncated: capped.was_truncated,
         byte_size: capped.byte_size,
         original_bytes: capped.original_bytes,
         dirty_files: dirty_files,
         has_index_lock: has_lock
       }}
    end
  end

  # ---------------------------------------------------------------------------
  # Guarded CAS Ref Update
  # ---------------------------------------------------------------------------

  def update_ref_cas(mirror_path, ref_name, new_sha, expected_old_sha, opts \\ [])
      when is_binary(mirror_path) and is_binary(ref_name) and is_binary(new_sha) and
             is_binary(expected_old_sha) do
    with :ok <- Changes.ensure_valid_ref_name(ref_name),
         :ok <- Changes.ensure_valid_sha(new_sha),
         :ok <- Changes.ensure_valid_expected_old_sha(expected_old_sha) do
      run_opts =
        Keyword.merge(Changes.cli_opts(opts), bare: true, read_only: false)

      case CLI.run_in_repo(
             mirror_path,
             ["update-ref", ref_name, new_sha, expected_old_sha],
             run_opts
           ) do
        {:ok, _} ->
          {:ok, %{ref: ref_name, old_sha: expected_old_sha, new_sha: new_sha}}

        {:error, {:git_error, _code, msg}} ->
          actual_sha = Changes.current_ref_sha(mirror_path, ref_name, opts)

          if Changes.cas_conflict_message?(msg) or
               actual_sha != expected_old_sha do
            {:error,
             {:cas_mismatch,
              %{
                ref: ref_name,
                expected_old_sha: expected_old_sha,
                actual_sha: actual_sha,
                message: msg
              }}}
          else
            {:error, {:git_error, msg}}
          end

        {:error, reason} ->
          {:error, reason}
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Removal, Pruning & Crash Reconciliation
  # ---------------------------------------------------------------------------

  def remove(mirror_path, worktree_path, opts \\ [])
      when is_binary(mirror_path) and is_binary(worktree_path) do
    run_opts =
      Keyword.merge(Changes.cli_opts(opts), bare: true, read_only: false)

    _ =
      Changes.remove_index_lock(
        worktree_path,
        Keyword.merge(Changes.cli_opts(opts), bare: false, read_only: true)
      )

    _ = CLI.run_in_repo(mirror_path, ["worktree", "remove", "--force", worktree_path], run_opts)

    if File.exists?(worktree_path) do
      _ = File.rm_rf(worktree_path)
    end

    _ = CLI.run_in_repo(mirror_path, ["worktree", "prune"], run_opts)

    if File.exists?(worktree_path) do
      {:error, {:worktree_removal_incomplete, worktree_path}}
    else
      :ok
    end
  end

  def reconcile_crashed_worktree(mirror_path, worktree_path, opts \\ [])
      when is_binary(mirror_path) and is_binary(worktree_path) do
    run_ref = Keyword.get(opts, :run_ref)
    result_sha = Keyword.get(opts, :result_commit_sha)

    current_sha =
      if is_binary(run_ref),
        do: Changes.current_ref_sha(mirror_path, run_ref, opts),
        else: nil

    already_promoted? =
      is_binary(run_ref) and CLI.valid_commit_sha?(result_sha) and is_binary(current_sha) and
        (current_sha == result_sha or
           Changes.ancestor_of?(mirror_path, result_sha, current_sha, opts))

    if already_promoted? do
      with :ok <- remove(mirror_path, worktree_path, opts) do
        {:ok, :already_promoted, %{ref: run_ref, commit_sha: result_sha, removed: true}}
      end
    else
      dirty_info =
        case capture_dirty_diff(worktree_path, opts) do
          {:ok, info} ->
            info

          {:error, :worktree_not_found} ->
            %{
              content: "",
              was_truncated: false,
              byte_size: 0,
              original_bytes: 0,
              dirty_files: [],
              has_index_lock: false
            }
        end

      with :ok <- remove(mirror_path, worktree_path, opts) do
        {:ok, :discarded,
         %{
           dirty_diff: dirty_info,
           had_index_lock: dirty_info.has_index_lock,
           removed: true
         }}
      end
    end
  end
end
