defmodule Beam.Git.Worktree do
  @moduledoc """
  Conditional Git worktree isolation for `edit` tasks, path-reservation
  compliance verification (`git status --porcelain` + `git diff --name-status`
  + symlink-escape detection), bounded redacted dirty-diff capture, guarded CAS
  ref updates (`git update-ref <ref> <new_sha> <expected_old_sha>`), and
  worktree pruning/crash reconciliation.
  """

  alias Beam.Git.{CLI, Mirror}
  alias Beam.Redactor

  @safe_id_regex ~r/\A[A-Za-z0-9][A-Za-z0-9._-]{0,127}\z/
  @zero_sha1 String.duplicate("0", 40)
  @zero_sha256 String.duplicate("0", 64)
  @default_dirty_diff_max_bytes 262_144
  @max_symlink_hops 40

  # ---------------------------------------------------------------------------
  # Path Layout & Normalization
  # ---------------------------------------------------------------------------

  @doc """
  Computes the deterministic worktree directory
  `<state_dir>/worktrees/<run_id>/<attempt_id>`.
  """
  @spec worktree_path(String.t(), String.t(), String.t()) :: {:ok, String.t()} | {:error, term()}
  def worktree_path(state_dir, run_id, attempt_id)
      when is_binary(state_dir) and state_dir != "" and is_binary(run_id) and
             is_binary(attempt_id) do
    cond do
      not valid_segment?(run_id) -> {:error, :invalid_run_id}
      not valid_segment?(attempt_id) -> {:error, :invalid_attempt_id}
      true -> {:ok, Path.join([state_dir, "worktrees", run_id, attempt_id])}
    end
  end

  @doc """
  Normalizes a repo-relative POSIX path for write reservations.

  Rejects empty paths, absolute paths, `..` traversal segments, NUL bytes, and
  `.git` control paths. Returns `"."` for repository root.
  """
  @spec normalize_path(String.t()) :: {:ok, String.t()} | {:error, term()}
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

          hd(segments) == ".git" ->
            {:error, :git_control_path_not_allowed}

          true ->
            {:ok, Enum.join(segments, "/")}
        end
    end
  end

  def normalize_path(_), do: {:error, :invalid_path}

  @doc """
  Returns true when `rel_path` falls within at least one normalized reserved
  path and is never a `.git` control file.
  """
  @spec path_within_reserved?(String.t(), [String.t()]) :: boolean()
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

  @doc """
  Creates a detached Git worktree strictly for `edit` tasks under
  `<state_dir>/worktrees/<run_id>/<attempt_id>` (or explicit `:worktree_path`).

  Enforces:
  - `read_only_mode != true`
  - `task_kind` must be `:edit` or `"edit"`
  - `reserved_paths` must be non-empty and valid
  - `base_commit_sha` must be a valid 40/64 hex commit SHA
  """
  @spec create(String.t(), keyword()) ::
          {:ok,
           %{
             worktree_path: String.t(),
             base_commit_sha: String.t(),
             reserved_paths: [String.t()]
           }}
          | {:error, term()}
  def create(mirror_path, opts) when is_binary(mirror_path) and is_list(opts) do
    task_kind = Keyword.get(opts, :task_kind)
    base_sha = Keyword.get(opts, :base_commit_sha)
    raw_reserved = Keyword.get(opts, :reserved_paths, [])

    with :ok <- Mirror.enforce_writable(opts),
         :ok <- ensure_edit_task(task_kind),
         {:ok, normalized_reserved} <- normalize_reserved_paths(raw_reserved),
         :ok <- ensure_valid_sha(base_sha),
         {:ok, wt_path} <- resolve_worktree_path(opts),
         :ok <- File.mkdir_p(Path.dirname(wt_path)),
         run_opts = Keyword.merge(cli_opts(opts), bare: true, read_only: false),
         {:ok, _} <-
           CLI.run_in_repo(mirror_path, ["worktree", "add", "--detach", wt_path, base_sha], run_opts) do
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

  @doc """
  Inspects `git status --porcelain=v1 -z -uall` and `git diff --name-status -z <base_sha>`,
  plus walks touched paths and parent directories for symlink escapes outside
  the worktree root or `.git` control-file tampering.
  """
  @spec validate_changes(String.t(), String.t(), [String.t()], keyword()) ::
          {:ok, %{changed_paths: [String.t()], reserved_paths: [String.t()]}}
          | {:error, {:path_reservation_violation, map()} | term()}
  def validate_changes(worktree_path, base_commit_sha, reserved_paths, opts \\ [])
      when is_binary(worktree_path) and is_binary(base_commit_sha) and is_list(reserved_paths) do
    run_opts = Keyword.merge(cli_opts(opts), bare: false, read_only: true)

    with {:ok, norm_reserved} <- normalize_reserved_paths(reserved_paths),
         :ok <- ensure_valid_sha(base_commit_sha),
         {:ok, status_raw} <-
           CLI.run_in_repo(worktree_path, ["status", "--porcelain=v1", "-z", "-uall"], run_opts),
         {:ok, diff_raw} <-
           CLI.run_in_repo(
             worktree_path,
             ["diff", "--name-status", "-z", base_commit_sha],
             run_opts
           ) do
      status_paths = parse_porcelain_z(status_raw)
      diff_paths = parse_diff_name_status_z(diff_raw)

      changed_paths =
        (status_paths ++ diff_paths)
        |> Enum.uniq()
        |> Enum.sort()

      real_root = canonical_realpath(worktree_path)

      {control_violations, out_of_bounds} =
        Enum.reduce(changed_paths, {[], []}, fn path, {ctrl_acc, oob_acc} ->
          cond do
            git_control_path?(path) ->
              {[path | ctrl_acc], oob_acc}

            not path_within_reserved?(path, norm_reserved) ->
              {ctrl_acc, [path | oob_acc]}

            true ->
              {ctrl_acc, oob_acc}
          end
        end)

      symlink_escapes = detect_symlink_escapes(worktree_path, real_root, changed_paths, norm_reserved)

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

  @doc """
  Validates path reservations and symlink boundaries, stages all verified
  changes, and commits them with Elixir-controlled author metadata and trailers.
  """
  @spec commit_verified_changes(String.t(), String.t(), [String.t()], keyword()) ::
          {:ok, String.t()} | {:error, term()}
  def commit_verified_changes(worktree_path, base_commit_sha, reserved_paths, opts \\ []) do
    with {:ok, %{changed_paths: changed_paths}} <-
           validate_changes(worktree_path, base_commit_sha, reserved_paths, opts) do
      if changed_paths == [] do
        {:error, :no_changes}
      else
        message = build_commit_message(opts)

        author_env = [
          {"GIT_AUTHOR_NAME", Keyword.get(opts, :author_name, "Beam Worker")},
          {"GIT_AUTHOR_EMAIL", Keyword.get(opts, :author_email, "worker@beam.local")},
          {"GIT_COMMITTER_NAME", Keyword.get(opts, :committer_name, "Beam Integrator")},
          {"GIT_COMMITTER_EMAIL", Keyword.get(opts, :committer_email, "integrator@beam.local")}
        ]

        run_opts =
          opts
          |> cli_opts()
          |> Keyword.merge(bare: false, read_only: false, env: author_env)

        with {:ok, _} <- CLI.run_in_repo(worktree_path, ["add", "--all"], run_opts),
             {:ok, _} <- CLI.run_in_repo(worktree_path, ["commit", "-m", message], run_opts),
             {:ok, head_out} <-
               CLI.run_in_repo(worktree_path, ["rev-parse", "--verify", "HEAD^{commit}"], run_opts) do
          sha = String.trim(head_out)
          if CLI.valid_commit_sha?(sha), do: {:ok, sha}, else: {:error, {:invalid_commit_sha, sha}}
        end
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Bounded Redacted Dirty-Diff Capture (Crash Recovery)
  # ---------------------------------------------------------------------------

  @doc """
  Captures a bounded, secret-redacted forensic summary of dirty/untracked files
  and `.git/index.lock` state inside `worktree_path`.
  """
  @spec capture_dirty_diff(String.t(), keyword()) ::
          {:ok,
           %{
             content: String.t(),
             was_truncated: boolean(),
             byte_size: non_neg_integer(),
             original_bytes: non_neg_integer(),
             dirty_files: [String.t()],
             has_index_lock: boolean()
           }}
          | {:error, term()}
  def capture_dirty_diff(worktree_path, opts \\ []) when is_binary(worktree_path) do
    max_bytes = Keyword.get(opts, :max_bytes, @default_dirty_diff_max_bytes)

    if not File.dir?(worktree_path) do
      {:error, :worktree_not_found}
    else
      run_opts = Keyword.merge(cli_opts(opts), bare: false, read_only: true)
      has_lock = has_index_lock?(worktree_path, run_opts)

      status_z =
        case CLI.run_in_repo(worktree_path, ["status", "--porcelain=v1", "-z", "-uall"], run_opts) do
          {:ok, out} -> out
          _ -> ""
        end

      dirty_files = parse_porcelain_z(status_z) |> Enum.uniq() |> Enum.sort()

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

      untracked_excerpts = build_untracked_excerpts(worktree_path, status_text)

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

  @doc """
  Atomically advances `ref_name` from `expected_old_sha` to `new_sha` via
  `git --git-dir <mirror_path> update-ref <ref_name> <new_sha> <expected_old_sha>`.

  Pass `""` (or a zero OID) for `expected_old_sha` to assert ref creation only.
  Returns `{:error, {:cas_mismatch, info}}` on stale OID conflict.
  """
  @spec update_ref_cas(String.t(), String.t(), String.t(), String.t(), keyword()) ::
          {:ok, %{ref: String.t(), old_sha: String.t(), new_sha: String.t()}}
          | {:error, {:cas_mismatch, map()} | term()}
  def update_ref_cas(mirror_path, ref_name, new_sha, expected_old_sha, opts \\ [])
      when is_binary(mirror_path) and is_binary(ref_name) and is_binary(new_sha) and
             is_binary(expected_old_sha) do
    with :ok <- ensure_valid_ref_name(ref_name),
         :ok <- ensure_valid_sha(new_sha),
         :ok <- ensure_valid_expected_old_sha(expected_old_sha) do
      run_opts = Keyword.merge(cli_opts(opts), bare: true, read_only: false)

      case CLI.run_in_repo(
             mirror_path,
             ["update-ref", ref_name, new_sha, expected_old_sha],
             run_opts
           ) do
        {:ok, _} ->
          {:ok, %{ref: ref_name, old_sha: expected_old_sha, new_sha: new_sha}}

        {:error, {:git_error, _code, msg}} ->
          actual_sha = current_ref_sha(mirror_path, ref_name, opts)

          if cas_conflict_message?(msg) or actual_sha != expected_old_sha do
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

  @doc """
  Clears any stale `index.lock`, force-removes `worktree_path`, prunes stale
  worktree metadata from `mirror_path`, and verifies `worktree_path` is gone.
  """
  @spec remove(String.t(), String.t(), keyword()) :: :ok | {:error, term()}
  def remove(mirror_path, worktree_path, opts \\ [])
      when is_binary(mirror_path) and is_binary(worktree_path) do
    run_opts = Keyword.merge(cli_opts(opts), bare: true, read_only: false)

    _ = remove_index_lock(worktree_path, Keyword.merge(cli_opts(opts), bare: false, read_only: true))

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

  @doc """
  Performs the pure Git phase of mid-edit crash reconciliation:
  1. Optional interrupted-promotion CAS check: if `:run_ref` already points to
     `:result_commit_sha`, cleans up the worktree and returns `{:ok, :already_promoted, ...}`.
  2. Otherwise captures a bounded redacted dirty diff + lock indicator, removes
     stale locks and the dirty worktree, prunes metadata, and returns
     `{:ok, :discarded, ...}`.
  """
  @spec reconcile_crashed_worktree(String.t(), String.t(), keyword()) ::
          {:ok, :already_promoted | :discarded, map()} | {:error, term()}
  def reconcile_crashed_worktree(mirror_path, worktree_path, opts \\ [])
      when is_binary(mirror_path) and is_binary(worktree_path) do
    run_ref = Keyword.get(opts, :run_ref)
    result_sha = Keyword.get(opts, :result_commit_sha)

    already_promoted? =
      is_binary(run_ref) and CLI.valid_commit_sha?(result_sha) and
        current_ref_sha(mirror_path, run_ref, opts) == result_sha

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

  # ---------------------------------------------------------------------------
  # Private Parsers & Symlink-Escape Resolver
  # ---------------------------------------------------------------------------

  defp parse_porcelain_z(""), do: []

  defp parse_porcelain_z(raw) when is_binary(raw) do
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

  defp parse_diff_name_status_z(""), do: []

  defp parse_diff_name_status_z(raw) when is_binary(raw) do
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

  defp detect_symlink_escapes(worktree_path, real_root, changed_paths, norm_reserved) do
    Enum.flat_map(changed_paths, fn rel_path ->
      check_path_ancestors_and_target(worktree_path, real_root, rel_path, norm_reserved)
    end)
    |> Enum.uniq()
  end

  defp check_path_ancestors_and_target(worktree_path, real_root, rel_path, norm_reserved) do
    segments = String.split(rel_path, "/", trim: true)

    prefixes =
      segments
      |> Enum.scan([], fn seg, acc -> acc ++ [seg] end)
      |> Enum.map(&Enum.join(&1, "/"))

    Enum.flat_map(prefixes, fn prefix ->
      full_path = Path.join(worktree_path, prefix)

      case File.lstat(full_path) do
        {:ok, %File.Stat{type: :symlink}} ->
          case resolve_symlink_target(full_path, 0) do
            {:error, :symlink_loop} ->
              [%{path: prefix, reason: :symlink_loop, target: nil}]

            {:ok, resolved_target} ->
              cond do
                not inside_root?(resolved_target, real_root) ->
                  [%{path: prefix, reason: :escapes_worktree_root, target: resolved_target}]

                true ->
                  rel_target = Path.relative_to(resolved_target, real_root)

                  cond do
                    git_control_path?(rel_target) ->
                      [%{path: prefix, reason: :targets_git_control, target: rel_target}]

                    not path_within_reserved?(rel_target, norm_reserved) ->
                      [%{path: prefix, reason: :targets_unreserved_path, target: rel_target}]

                    true ->
                      []
                  end
              end
          end

        _ ->
          []
      end
    end)
  end

  # Resolves a path (existing or dangling) fully through symlinks up to @max_symlink_hops.
  defp resolve_symlink_target(_path, hops) when hops > @max_symlink_hops do
    {:error, :symlink_loop}
  end

  defp resolve_symlink_target(path, hops) do
    expanded = Path.expand(path)

    case File.read_link(expanded) do
      {:ok, raw_target} ->
        next =
          if Path.type(raw_target) == :absolute do
            Path.expand(raw_target)
          else
            Path.expand(raw_target, Path.dirname(expanded))
          end

        resolve_symlink_target(next, hops + 1)

      {:error, _} ->
        {:ok, canonical_realpath(expanded)}
    end
  end

  # Canonicalizes an absolute path even when trailing segments don't exist yet
  # (handling macOS /var -> /private/var and /tmp -> /private/tmp).
  defp canonical_realpath(path) do
    abs = Path.expand(path)
    do_canonical_realpath(abs, [], 0)
  end

  defp do_canonical_realpath(current, tail, hops) when hops > @max_symlink_hops do
    Path.join([current | tail])
  end

  defp do_canonical_realpath(current, tail, hops) do
    case File.lstat(current) do
      {:ok, %File.Stat{type: :symlink}} ->
        case File.read_link(current) do
          {:ok, link} ->
            next =
              if Path.type(link) == :absolute do
                Path.expand(link)
              else
                Path.expand(link, Path.dirname(current))
              end

            do_canonical_realpath(next, tail, hops + 1)

          _ ->
            Path.join([current | tail])
        end

      {:ok, _stat} ->
        # Resolve parent components too so /var/folders/... becomes /private/var/folders/...
        parent = Path.dirname(current)

        if parent == current do
          Path.join([current | tail])
        else
          resolved_parent = do_canonical_realpath(parent, [], hops)
          Path.join([resolved_parent, Path.basename(current) | tail])
        end

      {:error, _} ->
        parent = Path.dirname(current)

        if parent == current do
          Path.join([current | tail])
        else
          do_canonical_realpath(parent, [Path.basename(current) | tail], hops)
        end
    end
  end

  defp inside_root?(resolved_target, real_root) do
    resolved_target == real_root or String.starts_with?(resolved_target, real_root <> "/")
  end

  defp git_control_path?(path) when is_binary(path) do
    norm = path |> String.replace("\\", "/") |> String.trim_leading("./")
    norm == ".git" or String.starts_with?(norm, ".git/") or norm == ".gitmodules"
  end

  defp build_untracked_excerpts(worktree_path, status_text) do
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
        if Path.type(raw) == :absolute, do: {:ok, raw}, else: {:ok, Path.expand(raw, worktree_path)}

      _ ->
        # Fallback: parse `.git` file (`gitdir: ...`) if git command failed due to corruption/lock
        dot_git = Path.join(worktree_path, ".git")

        case File.read(dot_git) do
          {:ok, "gitdir:" <> rest} ->
            raw = String.trim(rest)
            if Path.type(raw) == :absolute, do: {:ok, raw}, else: {:ok, Path.expand(raw, worktree_path)}

          _ ->
            if File.dir?(dot_git), do: {:ok, dot_git}, else: :error
        end
    end
  end

  defp has_index_lock?(worktree_path, run_opts) do
    case resolve_worktree_git_dir(worktree_path, run_opts) do
      {:ok, git_dir} -> File.exists?(Path.join(git_dir, "index.lock"))
      :error -> false
    end
  end

  defp remove_index_lock(worktree_path, run_opts) do
    case resolve_worktree_git_dir(worktree_path, run_opts) do
      {:ok, git_dir} ->
        lock = Path.join(git_dir, "index.lock")
        if File.exists?(lock), do: File.rm(lock), else: :ok

      :error ->
        :ok
    end
  end

  defp current_ref_sha(mirror_path, ref_name, opts) do
    run_opts = Keyword.merge(cli_opts(opts), bare: true, read_only: true)

    case CLI.run_in_repo(mirror_path, ["rev-parse", "--verify", ref_name], run_opts) do
      {:ok, out} ->
        sha = String.trim(out)
        if CLI.valid_commit_sha?(sha), do: sha, else: nil

      _ ->
        nil
    end
  end

  defp cas_conflict_message?(msg) when is_binary(msg) do
    down = String.downcase(msg)

    String.contains?(down, "cannot lock ref") or
      String.contains?(down, "but expected") or
      String.contains?(down, "already exists") or
      String.contains?(down, "is at ")
  end

  defp build_commit_message(opts) do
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

  defp ensure_edit_task(kind) when kind in [:edit, "edit"], do: :ok
  defp ensure_edit_task(_), do: {:error, :worktree_only_for_edit_tasks}

  defp normalize_reserved_paths([]), do: {:error, :empty_reserved_paths}

  defp normalize_reserved_paths(paths) when is_list(paths) do
    Enum.reduce_while(paths, {:ok, []}, fn raw, {:ok, acc} ->
      case normalize_path(raw) do
        {:ok, norm} -> {:cont, {:ok, [norm | acc]}}
        {:error, reason} -> {:halt, {:error, {:invalid_reserved_path, raw, reason}}}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, list |> Enum.reverse() |> Enum.uniq()}
      error -> error
    end
  end

  defp normalize_reserved_paths(_), do: {:error, :empty_reserved_paths}

  defp resolve_worktree_path(opts) do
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
          worktree_path(state_dir, run_id, attempt_id)
        else
          {:error, :missing_worktree_identity}
        end
    end
  end

  defp ensure_valid_sha(sha) do
    if CLI.valid_commit_sha?(sha), do: :ok, else: {:error, {:invalid_commit_sha, sha}}
  end

  defp ensure_valid_expected_old_sha(sha) when sha in ["", @zero_sha1, @zero_sha256], do: :ok
  defp ensure_valid_expected_old_sha(sha), do: ensure_valid_sha(sha)

  defp ensure_valid_ref_name(ref) when is_binary(ref) do
    if String.starts_with?(ref, "refs/") and not String.contains?(ref, "..") and
         not String.contains?(ref, "\0") do
      :ok
    else
      {:error, {:invalid_ref_name, ref}}
    end
  end

  defp valid_segment?(val) when is_binary(val) do
    Regex.match?(@safe_id_regex, val) and not String.contains?(val, "..")
  end

  defp cli_opts(opts) do
    Keyword.take(opts, [:git_bin, :timeout_ms])
  end
end
