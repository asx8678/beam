defmodule Beam.Git.Mirror do
  @moduledoc """
  Manages project bare Git mirrors, immutable commit SHA pinning, read-only
  snapshot export (`git archive` unpacked `a-w` without `.git`), PR base/head
  resolution, and read-only invariant enforcement.
  """

  import Bitwise

  alias Beam.Git.CLI

  @disabled_push_url "DISABLED_READ_ONLY"
  @safe_id_regex ~r/\A[A-Za-z0-9][A-Za-z0-9._-]{0,127}\z/

  @doc """
  Computes the managed local bare mirror path `<data_dir>/repos/<project_id>.git`.
  """
  @spec mirror_path(String.t(), keyword()) :: {:ok, String.t()} | {:error, term()}
  def mirror_path(project_id, opts \\ []) when is_binary(project_id) do
    if valid_segment?(project_id) do
      data_dir =
        Keyword.get(opts, :data_dir) ||
          Application.get_env(:beam, :data_dir) ||
          Path.expand("priv/data")

      {:ok, Path.join([data_dir, "repos", "#{project_id}.git"])}
    else
      {:error, :invalid_project_id}
    end
  end

  @doc """
  Enforces the read-only review run invariant before any mutating operation.
  """
  @spec enforce_writable(keyword() | map()) :: :ok | {:error, :read_only_review_run}
  def enforce_writable(opts) when is_list(opts) do
    if Keyword.get(opts, :read_only_mode, false) in [true, 1] do
      {:error, :read_only_review_run}
    else
      :ok
    end
  end

  def enforce_writable(map) when is_map(map) do
    if Map.get(map, :read_only_mode) in [true, 1] or Map.get(map, "read_only_mode") in [true, 1] do
      {:error, :read_only_review_run}
    else
      :ok
    end
  end

  @doc """
  Ensures a bare local mirror exists at `mirror_path` synced with `repo_url`.

  Options:
  - `:read_only_mode` / `:read_only` - when `true`, configures
    `remote.origin.pushurl = "DISABLED_READ_ONLY"`
  - `:fetch` - whether to fetch immediately (default `true`)
  - `:git_bin` / `:timeout_ms` - forwarded to `Beam.Git.CLI`
  """
  @spec ensure_mirror(String.t(), String.t(), keyword()) :: {:ok, String.t()} | {:error, term()}
  def ensure_mirror(repo_url, mirror_path, opts \\ [])
      when is_binary(repo_url) and repo_url != "" and is_binary(mirror_path) and mirror_path != "" do
    read_only? =
      Keyword.get(opts, :read_only_mode, false) in [true, 1] or
        Keyword.get(opts, :read_only, false) in [true, 1]

    cli_opts = cli_opts(opts)

    with :ok <- ensure_bare_repo(repo_url, mirror_path, cli_opts),
         :ok <- maybe_disable_push_url(mirror_path, read_only?, cli_opts),
         :ok <- if(Keyword.get(opts, :fetch, true), do: fetch(mirror_path, opts), else: :ok) do
      {:ok, mirror_path}
    end
  end

  @doc """
  Fetches all remote heads and tags from `origin` into the bare mirror without
  clobbering local `refs/beam/*` refs.
  """
  @spec fetch(String.t(), keyword()) :: :ok | {:error, term()}
  def fetch(mirror_path, opts \\ []) when is_binary(mirror_path) do
    extra_refspecs = Keyword.get(opts, :refspecs, [])

    refspecs =
      ["+refs/heads/*:refs/remotes/origin/*", "+refs/tags/*:refs/tags/*"] ++ extra_refspecs

    args = ["fetch", "--prune", "--no-tags", "origin" | refspecs]

    case CLI.run_in_repo(
           mirror_path,
           args,
           Keyword.merge(cli_opts(opts), bare: true, read_only: true)
         ) do
      {:ok, _} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  Pins `ref` (branch name, remote ref, tag, or SHA) to its full immutable
  40-char SHA-1 or 64-char SHA-256 commit SHA.
  """
  @spec pin_commit(String.t(), String.t(), keyword()) :: {:ok, String.t()} | {:error, term()}
  def pin_commit(mirror_path, ref, opts \\ [])
      when is_binary(mirror_path) and is_binary(ref) and ref != "" do
    effective_git_dir =
      if File.exists?(Path.join(mirror_path, ".git/HEAD")) do
        Path.join(mirror_path, ".git")
      else
        mirror_path
      end

    candidates = ref_candidates(ref)
    run_opts = Keyword.merge(cli_opts(opts), bare: true, read_only: true)

    result =
      Enum.find_value(candidates, fn candidate ->
        case CLI.run_in_repo(
               effective_git_dir,
               ["rev-parse", "--verify", "#{candidate}^{commit}"],
               run_opts
             ) do
          {:ok, out} ->
            sha = String.trim(out)
            if CLI.valid_commit_sha?(sha), do: {:ok, sha}, else: nil

          {:error, _} ->
            nil
        end
      end)

    case result do
      {:ok, sha} -> {:ok, sha}
      nil -> {:error, {:ref_not_found, ref}}
    end
  end

  @doc """
  Initializes `refs/beam/runs/<run_id>` pointing at immutable
  `base_commit_sha`. Forbidden when `read_only_mode: true`.
  """
  @spec init_run_branch(String.t(), String.t(), String.t(), keyword()) ::
          {:ok, String.t()} | {:error, term()}
  def init_run_branch(mirror_path, run_id, base_commit_sha, opts \\ [])
      when is_binary(mirror_path) and is_binary(run_id) and is_binary(base_commit_sha) do
    with :ok <- enforce_writable(opts),
         :ok <- validate_segment(run_id, :invalid_run_id),
         :ok <- validate_commit_sha(base_commit_sha),
         {:ok, ^base_commit_sha} <- pin_commit(mirror_path, base_commit_sha, opts) do
      ref = "refs/beam/runs/#{run_id}"
      run_opts = Keyword.merge(cli_opts(opts), bare: true, read_only: false)

      case CLI.run_in_repo(mirror_path, ["update-ref", ref, base_commit_sha], run_opts) do
        {:ok, _} -> {:ok, ref}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  @doc """
  Resolves and pins a PR's immutable `base_commit_sha` and `head_commit_sha`
  under `refs/beam/pr/<run_id>/{base,head}` and enforces read-only push
  disablement (`remote.origin.pushurl = "DISABLED_READ_ONLY"`).
  """
  @spec resolve_pr_commits(String.t(), String.t(), String.t(), String.t(), keyword()) ::
          {:ok,
           %{
             base_commit_sha: String.t(),
             head_commit_sha: String.t(),
             base_ref: String.t(),
             head_ref: String.t(),
             read_only_mode: true
           }}
          | {:error, term()}
  def resolve_pr_commits(mirror_path, run_id, base_ref, head_ref, opts \\ [])
      when is_binary(mirror_path) and is_binary(run_id) and is_binary(base_ref) and
             is_binary(head_ref) do
    run_opts = Keyword.merge(cli_opts(opts), bare: true, read_only: false)

    with :ok <- validate_segment(run_id, :invalid_run_id),
         :ok <- maybe_disable_push_url(mirror_path, true, cli_opts(opts)),
         {:ok, base_sha} <- pin_commit(mirror_path, base_ref, opts),
         {:ok, head_sha} <- pin_commit(mirror_path, head_ref, opts),
         pr_base_ref = "refs/beam/pr/#{run_id}/base",
         pr_head_ref = "refs/beam/pr/#{run_id}/head",
         {:ok, _} <- CLI.run_in_repo(mirror_path, ["update-ref", pr_base_ref, base_sha], run_opts),
         {:ok, _} <- CLI.run_in_repo(mirror_path, ["update-ref", pr_head_ref, head_sha], run_opts) do
      {:ok,
       %{
         base_commit_sha: base_sha,
         head_commit_sha: head_sha,
         base_ref: pr_base_ref,
         head_ref: pr_head_ref,
         read_only_mode: true
       }}
    end
  end

  @doc """
  Exports an immutable commit snapshot via `git archive` (zero `.git` metadata),
  validates archive entries against path traversal, unpacks to `dest_dir`, and
  applies `chmod -R a-w` so read-only investigations cannot modify files.
  """
  @spec export_readonly_snapshot(String.t(), String.t(), String.t(), keyword()) ::
          {:ok,
           %{
             path: String.t(),
             commit_sha: String.t(),
             file_count: non_neg_integer(),
             read_only: true
           }}
          | {:error, term()}
  def export_readonly_snapshot(mirror_path, commit_sha, dest_dir, opts \\ [])
      when is_binary(mirror_path) and is_binary(commit_sha) and is_binary(dest_dir) do
    with :ok <- validate_commit_sha(commit_sha),
         {:ok, ^commit_sha} <- pin_commit(mirror_path, commit_sha, opts) do
      tmp_tar =
        Path.join(
          System.tmp_dir!(),
          "beam_archive_#{System.unique_integer([:positive, :monotonic])}.tar"
        )

      try do
        run_opts = Keyword.merge(cli_opts(opts), bare: true, read_only: true)

        with {:ok, _} <-
               CLI.run_in_repo(
                 mirror_path,
                 ["archive", "--format=tar", "-o", tmp_tar, commit_sha],
                 run_opts
               ),
             {:ok, entries} <- inspect_tar_entries(tmp_tar),
             :ok <- validate_tar_entries(entries),
             :ok <- prepare_clean_dest_dir(dest_dir),
             :ok <- extract_tar(tmp_tar, dest_dir),
             :ok <- verify_no_phantom_pax_header(entries, dest_dir),
             :ok <- verify_extracted_tree_safe(dest_dir),
             :ok <- verify_no_git_dir(dest_dir),
             :ok <- make_tree_readonly(dest_dir) do
          file_count =
            Enum.count(entries, fn {name, type} ->
              type == :regular and not String.ends_with?(name, "/")
            end)

          {:ok,
           %{
             path: dest_dir,
             commit_sha: commit_sha,
             file_count: file_count,
             read_only: true
           }}
        else
          {:error, reason} ->
            _ = cleanup_readonly_snapshot(dest_dir)
            {:error, reason}
        end
      after
        _ = File.rm(tmp_tar)
      end
    end
  end

  @doc """
  Restores owner write bits on a read-only snapshot tree and deletes `dest_dir`.
  """
  @spec cleanup_readonly_snapshot(String.t()) :: :ok | {:error, term()}
  def cleanup_readonly_snapshot(dest_dir) when is_binary(dest_dir) do
    if File.exists?(dest_dir) do
      _ = make_tree_writable(dest_dir)

      case File.rm_rf(dest_dir) do
        {:ok, _} -> :ok
        {:error, reason, path} -> {:error, {:cleanup_failed, reason, path}}
      end
    else
      :ok
    end
  end

  @doc """
  Returns true when `remote.origin.pushurl` is locked to `"DISABLED_READ_ONLY"`.
  """
  @spec push_disabled?(String.t(), keyword()) :: boolean()
  def push_disabled?(mirror_path, opts \\ []) when is_binary(mirror_path) do
    run_opts = Keyword.merge(cli_opts(opts), bare: true, read_only: true)

    case CLI.run_in_repo(mirror_path, ["config", "--get", "remote.origin.pushurl"], run_opts) do
      {:ok, out} -> String.trim(out) == @disabled_push_url
      _ -> false
    end
  end

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp ensure_bare_repo(repo_url, mirror_path, cli_opts) do
    if File.exists?(Path.join(mirror_path, "HEAD")) do
      run_opts = Keyword.merge(cli_opts, bare: true, read_only: false)

      case CLI.run_in_repo(mirror_path, ["remote", "set-url", "origin", repo_url], run_opts) do
        {:ok, _} ->
          :ok

        {:error, _} ->
          case CLI.run_in_repo(mirror_path, ["remote", "add", "origin", repo_url], run_opts) do
            {:ok, _} -> :ok
            {:error, reason} -> {:error, reason}
          end
      end
    else
      with :ok <- File.mkdir_p(mirror_path),
           {:ok, _} <-
             CLI.run(["init", "--bare", mirror_path], Keyword.put(cli_opts, :read_only, false)),
           run_opts = Keyword.merge(cli_opts, bare: true, read_only: false),
           {:ok, _} <-
             CLI.run_in_repo(mirror_path, ["remote", "add", "origin", repo_url], run_opts) do
        :ok
      end
    end
  end

  defp maybe_disable_push_url(mirror_path, true, cli_opts) do
    run_opts = Keyword.merge(cli_opts, bare: true, read_only: false)

    case CLI.run_in_repo(
           mirror_path,
           ["config", "remote.origin.pushurl", @disabled_push_url],
           run_opts
         ) do
      {:ok, _} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp maybe_disable_push_url(_mirror_path, false, _cli_opts), do: :ok

  defp ref_candidates(ref) do
    cond do
      CLI.valid_commit_sha?(ref) ->
        [ref]

      String.starts_with?(ref, "refs/") ->
        [ref]

      true ->
        [ref, "refs/remotes/origin/#{ref}", "refs/heads/#{ref}", "refs/tags/#{ref}"]
        |> Enum.uniq()
    end
  end

  defp inspect_tar_entries(tar_path) do
    case :erl_tar.table(String.to_charlist(tar_path), [:verbose]) do
      {:ok, entries} ->
        normalized =
          Enum.map(entries, fn
            {name, type, _size, _mtime, _mode, _uid, _gid} -> {List.to_string(name), type}
            name when is_list(name) -> {List.to_string(name), :regular}
          end)

        {:ok, normalized}

      {:error, reason} ->
        {:error, {:tar_inspect_failed, reason}}
    end
  end

  defp validate_tar_entries(entries) do
    bad =
      entries
      |> Enum.reject(&pax_global_header?/1)
      |> Enum.find(fn {name, type} ->
        segments =
          name
          |> String.replace("\\", "/")
          |> String.split("/", trim: true)

        type not in [:regular, :directory] or
          String.starts_with?(name, "/") or
          String.starts_with?(name, "\\") or
          String.contains?(name, "\0") or
          ".." in segments or
          Enum.any?(segments, &(String.downcase(&1) == ".git"))
      end)

    case bad do
      nil ->
        :ok

      {name, type} when type in [:symlink, :link] ->
        {:error, {:unsafe_archive_link_entry, name, type}}

      {name, type} when type not in [:regular, :directory] ->
        {:error, {:unsafe_archive_entry_type, name, type}}

      {name, _} ->
        {:error, {:unsafe_archive_entry, name}}
    end
  end

  defp pax_global_header?({"pax_global_header", :unknown}), do: true
  defp pax_global_header?(_), do: false

  defp verify_no_phantom_pax_header(entries, dest_dir) do
    has_pax_meta? = Enum.any?(entries, &pax_global_header?/1)

    has_regular_pax_file? =
      Enum.any?(entries, fn {name, type} -> name == "pax_global_header" and type == :regular end)

    if has_pax_meta? and not has_regular_pax_file? do
      pax_path = Path.join(dest_dir, "pax_global_header")

      case File.lstat(pax_path) do
        {:error, :enoent} -> :ok
        {:ok, _} -> {:error, {:unsafe_extracted_pax_header, pax_path}}
        {:error, reason} -> {:error, {:extracted_stat_failed, pax_path, reason}}
      end
    else
      :ok
    end
  end

  defp verify_extracted_tree_safe(dest_dir) do
    walk_verify_extracted(dest_dir)
  end

  defp walk_verify_extracted(dir) do
    case File.ls(dir) do
      {:ok, entries} ->
        Enum.reduce_while(entries, :ok, fn entry, :ok ->
          path = Path.join(dir, entry)

          cond do
            String.downcase(entry) == ".git" ->
              {:halt, {:error, :snapshot_contains_git_metadata}}

            true ->
              case File.lstat(path) do
                {:ok, %File.Stat{type: :regular}} ->
                  {:cont, :ok}

                {:ok, %File.Stat{type: :directory}} ->
                  case walk_verify_extracted(path) do
                    :ok -> {:cont, :ok}
                    {:error, reason} -> {:halt, {:error, reason}}
                  end

                {:ok, %File.Stat{type: type}} ->
                  {:halt, {:error, {:unsafe_extracted_entry_type, path, type}}}

                {:error, reason} ->
                  {:halt, {:error, {:extracted_stat_failed, path, reason}}}
              end
          end
        end)

      {:error, reason} ->
        {:error, {:extracted_ls_failed, dir, reason}}
    end
  end

  defp prepare_clean_dest_dir(dest_dir) do
    if File.exists?(dest_dir) do
      _ = make_tree_writable(dest_dir)
      _ = File.rm_rf(dest_dir)
    end

    File.mkdir_p(dest_dir)
  end

  defp extract_tar(tar_path, dest_dir) do
    case :erl_tar.extract(String.to_charlist(tar_path), [{:cwd, String.to_charlist(dest_dir)}]) do
      :ok -> :ok
      {:error, reason} -> {:error, {:tar_extract_failed, reason}}
    end
  end

  defp verify_no_git_dir(dest_dir) do
    if File.exists?(Path.join(dest_dir, ".git")) do
      {:error, :snapshot_contains_git_metadata}
    else
      :ok
    end
  end

  defp make_tree_readonly(root) do
    case File.ls(root) do
      {:ok, entries} ->
        Enum.each(entries, fn entry ->
          path = Path.join(root, entry)

          case File.lstat(path) do
            {:ok, %File.Stat{type: :directory}} ->
              make_tree_readonly(path)

            {:ok, %File.Stat{type: :symlink}} ->
              :ok

            {:ok, %File.Stat{mode: mode}} ->
              _ = File.chmod(path, band(mode, bnot(0o222)))

            _ ->
              :ok
          end
        end)

        case File.lstat(root) do
          {:ok, %File.Stat{mode: mode}} ->
            _ = File.chmod(root, band(mode, bnot(0o222)))
            :ok

          _ ->
            :ok
        end

      {:error, reason} ->
        {:error, {:chmod_readonly_failed, reason}}
    end
  end

  defp make_tree_writable(root) do
    case File.lstat(root) do
      {:ok, %File.Stat{type: :directory, mode: mode}} ->
        _ = File.chmod(root, bor(mode, 0o700))

        case File.ls(root) do
          {:ok, entries} ->
            Enum.each(entries, fn entry ->
              make_tree_writable(Path.join(root, entry))
            end)

          _ ->
            :ok
        end

      {:ok, %File.Stat{type: :symlink}} ->
        :ok

      {:ok, %File.Stat{mode: mode}} ->
        _ = File.chmod(root, bor(mode, 0o600))

      _ ->
        :ok
    end

    :ok
  end

  defp validate_commit_sha(sha) do
    if CLI.valid_commit_sha?(sha), do: :ok, else: {:error, {:invalid_commit_sha, sha}}
  end

  defp validate_segment(val, err_atom) do
    if valid_segment?(val), do: :ok, else: {:error, err_atom}
  end

  defp valid_segment?(val) when is_binary(val) do
    Regex.match?(@safe_id_regex, val) and not String.contains?(val, "..")
  end

  defp valid_segment?(_), do: false

  defp cli_opts(opts) do
    Keyword.take(opts, [:git_bin, :timeout_ms, :env])
  end
end
