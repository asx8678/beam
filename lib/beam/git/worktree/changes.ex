defmodule Beam.Git.Worktree.Changes do
  @moduledoc false
  alias Beam.Git.Worktree.Checkout
  alias Beam.Git.CLI
  @safe_id_regex ~r/\A[A-Za-z0-9][A-Za-z0-9._-]{0,127}\z/
  @zero_sha1 String.duplicate("0", 40)
  @zero_sha256 String.duplicate("0", 64)
  @max_symlink_hops 40

  # ---------------------------------------------------------------------------
  # Path Layout & Normalization
  # ---------------------------------------------------------------------------

  def parse_porcelain_z(""), do: []

  def parse_porcelain_z(raw) when is_binary(raw) do
    tokens = :binary.split(raw, <<0>>, [:global])
    do_parse_porcelain_z(tokens, [])
  end

  defp do_parse_porcelain_z([], acc), do: Enum.reverse(acc)

  defp do_parse_porcelain_z(["" | rest], acc), do: do_parse_porcelain_z(rest, acc)

  defp do_parse_porcelain_z([entry | rest], acc) do
    if byte_size(entry) >= 4 do
      <<x::binary-size(1), y::binary-size(1), " ", path::binary>> = entry

      if x in ["R", "C"] or y in ["R", "C"] do
        case rest do
          [orig_path | tail] when orig_path != "" ->
            do_parse_porcelain_z(tail, [orig_path, path | acc])

          _ ->
            do_parse_porcelain_z(rest, [path | acc])
        end
      else
        do_parse_porcelain_z(rest, [path | acc])
      end
    else
      do_parse_porcelain_z(rest, acc)
    end
  end

  def parse_diff_name_status_z(""), do: []

  def parse_diff_name_status_z(raw) when is_binary(raw) do
    tokens = :binary.split(raw, <<0>>, [:global])
    do_parse_diff_z(tokens, [])
  end

  defp do_parse_diff_z([], acc), do: Enum.reverse(acc)

  defp do_parse_diff_z(["" | rest], acc), do: do_parse_diff_z(rest, acc)

  defp do_parse_diff_z([status | rest], acc) do
    if String.starts_with?(status, "R") or String.starts_with?(status, "C") do
      case rest do
        [old_p, new_p | tail] -> do_parse_diff_z(tail, [new_p, old_p | acc])
        _ -> Enum.reverse(acc)
      end
    else
      case rest do
        [path | tail] when path != "" -> do_parse_diff_z(tail, [path | acc])
        _ -> Enum.reverse(acc)
      end
    end
  end

  def detect_symlink_escapes(real_root, changed_paths, norm_reserved) do
    Enum.flat_map(changed_paths, fn rel_path ->
      check_path_ancestors_and_target(real_root, rel_path, norm_reserved)
    end)
    |> Enum.uniq()
  end

  defp check_path_ancestors_and_target(real_root, rel_path, norm_reserved) do
    segments =
      rel_path
      |> String.replace("\\", "/")
      |> String.split("/", trim: true)

    prefixes =
      segments
      |> Enum.scan([], fn seg, acc -> acc ++ [seg] end)
      |> Enum.map(&Enum.join(&1, "/"))

    prefix_findings =
      Enum.flat_map(prefixes, fn prefix ->
        # Resolve parent prefix component-by-component without lexical pre-expansion,
        # then check if this prefix itself is a symlink (or traverses one).
        full_raw = real_root <> "/" <> prefix

        case File.lstat(full_raw) do
          {:ok, %File.Stat{type: :symlink}} ->
            verify_symlink_resolution(prefix, full_raw, real_root, norm_reserved)

          _ ->
            []
        end
      end)

    # Also verify full target resolution component-by-component starting from real_root
    # so writes traversing pre-existing or chained intermediate symlinks are caught
    # without falsely flagging regular non-symlink out-of-bounds files.
    final_findings =
      case resolve_components(real_root, segments, 0) do
        {:error, :symlink_loop} ->
          [%{path: rel_path, reason: :symlink_loop, target: nil}]

        {:error, reason} ->
          [%{path: rel_path, reason: reason, target: nil}]

        {:ok, _resolved_target, 0} ->
          []

        {:ok, resolved_target, _hops} ->
          cond do
            not inside_root?(resolved_target, real_root) ->
              [%{path: rel_path, reason: :escapes_worktree_root, target: resolved_target}]

            true ->
              rel_target = Path.relative_to(resolved_target, real_root)

              cond do
                git_control_path?(rel_target) ->
                  [%{path: rel_path, reason: :targets_git_control, target: rel_target}]

                not Checkout.path_within_reserved?(rel_target, norm_reserved) ->
                  [%{path: rel_path, reason: :targets_unreserved_path, target: rel_target}]

                true ->
                  []
              end
          end
      end

    prefix_findings ++ final_findings
  end

  defp verify_symlink_resolution(prefix, full_raw, real_root, norm_reserved) do
    case canonical_realpath_strict(full_raw) do
      {:error, :symlink_loop} ->
        [%{path: prefix, reason: :symlink_loop, target: nil}]

      {:error, reason} ->
        [%{path: prefix, reason: reason, target: nil}]

      {:ok, resolved_target} ->
        cond do
          not inside_root?(resolved_target, real_root) ->
            [%{path: prefix, reason: :escapes_worktree_root, target: resolved_target}]

          true ->
            rel_target = Path.relative_to(resolved_target, real_root)

            cond do
              git_control_path?(rel_target) ->
                [%{path: prefix, reason: :targets_git_control, target: rel_target}]

              not Checkout.path_within_reserved?(rel_target, norm_reserved) ->
                [%{path: prefix, reason: :targets_unreserved_path, target: rel_target}]

              true ->
                []
            end
        end
    end
  end

  # Resolves an absolute path strictly component-by-component WITHOUT lexical
  # `Path.expand/2` pre-expansion (so `symlink/../outside` follows `symlink`
  # before applying `..`) and fails closed on hop-limit exhaustion (`@max_symlink_hops`).

  def canonical_realpath_strict(abs_path) when is_binary(abs_path) do
    segments =
      abs_path
      |> String.replace("\\", "/")
      |> String.split("/", trim: true)

    case resolve_components("/", segments, 0) do
      {:ok, resolved, _hops} -> {:ok, resolved}
      {:error, reason} -> {:error, reason}
    end
  end

  defp resolve_components(_current, _segments, hops) when hops > @max_symlink_hops do
    {:error, :symlink_loop}
  end

  defp resolve_components(current, [], hops), do: {:ok, current, hops}

  defp resolve_components(current, ["." | rest], hops) do
    resolve_components(current, rest, hops)
  end

  defp resolve_components(current, [".." | rest], hops) do
    resolve_components(Path.dirname(current), rest, hops)
  end

  defp resolve_components(current, [seg | rest], hops) do
    candidate = if current == "/", do: "/" <> seg, else: current <> "/" <> seg

    case File.lstat(candidate) do
      {:ok, %File.Stat{type: :symlink}} ->
        case File.read_link(candidate) do
          {:ok, raw_target} ->
            target_segments =
              raw_target
              |> String.replace("\\", "/")
              |> String.split("/", trim: true)

            if Path.type(raw_target) == :absolute do
              resolve_components("/", target_segments ++ rest, hops + 1)
            else
              resolve_components(current, target_segments ++ rest, hops + 1)
            end

          {:error, reason} ->
            {:error, {:symlink_unreadable, reason}}
        end

      {:ok, _stat} ->
        resolve_components(candidate, rest, hops)

      {:error, :enoent} ->
        resolve_components(candidate, rest, hops)

      {:error, reason} ->
        {:error, {:symlink_stat_failed, reason}}
    end
  end

  defp inside_root?(resolved_target, real_root) do
    resolved_target == real_root or String.starts_with?(resolved_target, real_root <> "/")
  end

  def git_control_path?(path) when is_binary(path) do
    path
    |> String.replace("\\", "/")
    |> String.split("/", trim: true)
    |> Enum.any?(&git_control_segment?/1)
  end

  def git_control_segment?(seg) when is_binary(seg) do
    String.downcase(seg) in [".git", ".gitmodules", ".gitattributes"]
  end

  def build_untracked_excerpts(worktree_path, status_text) do
    untracked =
      status_text
      |> String.split("\n", trim: true)
      |> Enum.flat_map(fn
        "?? " <> rel -> [String.trim(rel)]
        _ -> []
      end)

    if untracked == [] do
      ""
    else
      excerpts =
        Enum.map_join(untracked, "\n", fn rel ->
          full = Path.join(worktree_path, rel)

          case File.lstat(full) do
            {:ok, %File.Stat{type: :regular}} ->
              snippet =
                case File.open(full, [:read, :binary]) do
                  {:ok, io} ->
                    try do
                      case IO.binread(io, 4_096) do
                        bin when is_binary(bin) -> bin
                        _ -> ""
                      end
                    after
                      File.close(io)
                    end

                  _ ->
                    ""
                end

              "--- untracked: #{rel} ---\n#{snippet}"

            {:ok, %File.Stat{type: :symlink}} ->
              target =
                case File.read_link(full) do
                  {:ok, t} -> t
                  _ -> "?"
                end

              "--- untracked symlink: #{rel} -> #{target} ---"

            _ ->
              "--- untracked: #{rel} ---"
          end
        end)

      "=== UNTRACKED FILES ===\n" <> excerpts
    end
  end

  defp resolve_worktree_git_dir(worktree_path, run_opts) do
    case CLI.run_in_repo(worktree_path, ["rev-parse", "--git-dir"], run_opts) do
      {:ok, out} ->
        raw = String.trim(out)

        if Path.type(raw) == :absolute,
          do: {:ok, raw},
          else: {:ok, Path.expand(raw, worktree_path)}

      _ ->
        # Fallback: parse `.git` file (`gitdir: ...`) if git command failed due to corruption/lock
        dot_git = Path.join(worktree_path, ".git")

        case File.read(dot_git) do
          {:ok, "gitdir:" <> rest} ->
            raw = String.trim(rest)

            if Path.type(raw) == :absolute,
              do: {:ok, raw},
              else: {:ok, Path.expand(raw, worktree_path)}

          _ ->
            if File.dir?(dot_git), do: {:ok, dot_git}, else: :error
        end
    end
  end

  def has_index_lock?(worktree_path, run_opts) do
    case resolve_worktree_git_dir(worktree_path, run_opts) do
      {:ok, git_dir} -> File.exists?(Path.join(git_dir, "index.lock"))
      :error -> false
    end
  end

  def remove_index_lock(worktree_path, run_opts) do
    case resolve_worktree_git_dir(worktree_path, run_opts) do
      {:ok, git_dir} ->
        lock = Path.join(git_dir, "index.lock")
        if File.exists?(lock), do: File.rm(lock), else: :ok

      :error ->
        :ok
    end
  end

  def current_ref_sha(mirror_path, ref_name, opts) do
    run_opts = Keyword.merge(cli_opts(opts), bare: true, read_only: true)

    case CLI.run_in_repo(mirror_path, ["rev-parse", "--verify", ref_name], run_opts) do
      {:ok, out} ->
        sha = String.trim(out)
        if CLI.valid_commit_sha?(sha), do: sha, else: nil

      _ ->
        nil
    end
  end

  def ancestor_of?(mirror_path, ancestor_sha, descendant_sha, opts) do
    run_opts = Keyword.merge(cli_opts(opts), bare: true, read_only: true)

    case CLI.run_in_repo(
           mirror_path,
           ["merge-base", "--is-ancestor", ancestor_sha, descendant_sha],
           run_opts
         ) do
      {:ok, _} -> true
      _ -> false
    end
  end

  def cas_conflict_message?(msg) when is_binary(msg) do
    down = String.downcase(msg)

    String.contains?(down, "cannot lock ref") or
      String.contains?(down, "but expected") or
      String.contains?(down, "already exists") or
      String.contains?(down, "is at ")
  end

  def build_commit_message(opts) do
    subject = Keyword.get(opts, :message, "Apply verified Beam edit")
    task_id = Keyword.get(opts, :task_id)
    attempt_id = Keyword.get(opts, :attempt_id)

    trailers =
      [
        task_id && "Beam-Task-Id: #{task_id}",
        attempt_id && "Beam-Attempt-Id: #{attempt_id}"
      ]
      |> Enum.reject(&is_nil/1)

    case trailers do
      [] -> subject
      lines -> subject <> "\n\n" <> Enum.join(lines, "\n")
    end
  end

  def ensure_edit_task(kind) when kind in [:edit, "edit"], do: :ok

  def ensure_edit_task(_), do: {:error, :worktree_only_for_edit_tasks}

  def normalize_reserved_paths([]), do: {:error, :empty_reserved_paths}

  def normalize_reserved_paths(paths) when is_list(paths) do
    Enum.reduce_while(paths, {:ok, []}, fn raw, {:ok, acc} ->
      case Checkout.normalize_path(raw) do
        {:ok, norm} -> {:cont, {:ok, [norm | acc]}}
        {:error, reason} -> {:halt, {:error, {:invalid_reserved_path, raw, reason}}}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, list |> Enum.reverse() |> Enum.uniq()}
      error -> error
    end
  end

  def normalize_reserved_paths(_), do: {:error, :empty_reserved_paths}

  def resolve_worktree_path(opts) do
    case Keyword.get(opts, :worktree_path) do
      path when is_binary(path) and path != "" ->
        {:ok, path}

      _ ->
        state_dir =
          Keyword.get(opts, :state_dir) ||
            Application.get_env(:beam, :state_dir) ||
            Path.join(System.tmp_dir!(), "beam_state")

        run_id = Keyword.get(opts, :run_id)
        attempt_id = Keyword.get(opts, :attempt_id)

        if is_binary(run_id) and is_binary(attempt_id) do
          Checkout.worktree_path(state_dir, run_id, attempt_id)
        else
          {:error, :missing_worktree_identity}
        end
    end
  end

  def ensure_valid_sha(sha) do
    if CLI.valid_commit_sha?(sha), do: :ok, else: {:error, {:invalid_commit_sha, sha}}
  end

  def ensure_valid_expected_old_sha(sha) when sha in ["", @zero_sha1, @zero_sha256], do: :ok

  def ensure_valid_expected_old_sha(sha), do: ensure_valid_sha(sha)

  def ensure_valid_ref_name(ref) when is_binary(ref) do
    if String.starts_with?(ref, "refs/") and not String.contains?(ref, "..") and
         not String.contains?(ref, "\0") do
      :ok
    else
      {:error, {:invalid_ref_name, ref}}
    end
  end

  def valid_segment?(val) when is_binary(val) do
    Regex.match?(@safe_id_regex, val) and not String.contains?(val, "..")
  end

  def cli_opts(opts) do
    Keyword.take(opts, [:git_bin, :timeout_ms])
  end
end
