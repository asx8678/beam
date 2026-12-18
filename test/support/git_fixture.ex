defmodule Beam.TestSupport.GitFixture do
  @moduledoc """
  Creates disposable local bare + working Git fixture repositories with
  commits, branches, worktrees, and intentional-bug reproducer fixtures for
  deterministic macOS local testing.

  All Git commands run with explicit argv lists, disabled hooks/fsmonitor/
  submodules, `GIT_TERMINAL_PROMPT=0`, and deterministic author metadata.
  """

  alias Beam.Preflight

  @default_branch "main"

  @base_git_args [
    "-c",
    "core.hooksPath=/dev/null",
    "-c",
    "core.fsmonitor=false",
    "-c",
    "submodule.recurse=false"
  ]

  @doc """
  Creates a disposable local bare remote (`origin.git`) and working clone
  (`work/`) with an initial commit pushed to `origin`.

  Options:
  - `:files` - map of relative file paths to string contents
  - `:branch` - default branch name (default `"main"`)
  - `:commit_message` - initial commit message
  """
  @spec create_repo(keyword()) :: %{
          root_dir: String.t(),
          bare_path: String.t(),
          work_path: String.t(),
          default_branch: String.t(),
          base_sha: String.t(),
          git_bin: String.t()
        }
  def create_repo(opts \\ []) do
    {:ok, git_bin} = Preflight.git_executable()
    branch = Keyword.get(opts, :branch, @default_branch)
    commit_message = Keyword.get(opts, :commit_message, "Initial fixture commit")

    files =
      Keyword.get(opts, :files, %{
        "README.md" => "# Fixture Repo\n\nDeterministic local test repository.\n",
        "lib/sample.ex" => "defmodule Sample do\n  def greeting, do: :ok\nend\n"
      })

    root_dir =
      Path.join(
        System.tmp_dir!(),
        "beam_git_fixture_#{System.unique_integer([:positive, :monotonic])}"
      )

    bare_path = Path.join(root_dir, "origin.git")
    work_path = Path.join(root_dir, "work")

    File.mkdir_p!(bare_path)
    File.mkdir_p!(work_path)

    git!(git_bin, ["-c", "init.defaultBranch=#{branch}", "init", "--bare", bare_path])
    git!(git_bin, ["-c", "init.defaultBranch=#{branch}", "init", work_path])
    git!(git_bin, ["-C", work_path, "remote", "add", "origin", bare_path])

    {:ok, base_sha} = commit_files(work_path, files, commit_message, git_bin: git_bin)
    git!(git_bin, ["-C", work_path, "push", "-u", "origin", branch])

    %{
      root_dir: root_dir,
      bare_path: bare_path,
      work_path: work_path,
      default_branch: branch,
      base_sha: base_sha,
      git_bin: git_bin
    }
  end

  @doc """
  Creates a disposable fixture repo containing an intentional off-by-one bug in
  `lib/pricing.ex` and a standalone reproducer script `test/reproducer.exs`
  that fails on baseline and passes once the bug is fixed.
  """
  @spec create_bug_fixture(keyword()) :: map()
  def create_bug_fixture(opts \\ []) do
    files = %{
      "README.md" =>
        "# Pricing Fixture\n\nIntentional bug fixture for reproducer & fix verification.\n",
      "lib/pricing.ex" => """
      defmodule FixturePricing do
        @doc "Applies percentage discount (0..100) to integer cents."
        def apply_discount(cents, pct) when is_integer(cents) and is_integer(pct) do
          # Intentional bug: subtracts 1 extra cent on non-zero discounts
          if pct > 0 do
            cents - div(cents * pct, 100) - 1
          else
            cents
          end
        end
      end
      """,
      "test/reproducer.exs" => """
      Code.require_file("../lib/pricing.ex", __DIR__)

      actual = FixturePricing.apply_discount(1000, 10)
      expected = 900

      if actual != expected do
        IO.puts(:stderr, "FAIL: expected \#{expected}, got \#{actual}")
        System.halt(1)
      end

      IO.puts("PASS: apply_discount(1000, 10) == 900")
      """
    }

    create_repo(
      Keyword.merge([files: files, commit_message: "Seed intentional pricing bug"], opts)
    )
  end

  @doc """
  Writes `files` (relative path => contents) into `work_path`, stages them,
  commits, and returns `{:ok, full_commit_sha}`.
  """
  @spec commit_files(String.t(), %{String.t() => String.t()}, String.t(), keyword()) ::
          {:ok, String.t()}
  def commit_files(work_path, files, message, opts \\ []) when is_map(files) do
    git_bin = resolve_git_bin!(opts)

    Enum.each(files, fn {rel_path, content} ->
      abs_path = Path.join(work_path, rel_path)
      File.mkdir_p!(Path.dirname(abs_path))
      File.write!(abs_path, content)
    end)

    git!(git_bin, ["-C", work_path, "add", "--all"])
    git!(git_bin, ["-C", work_path, "commit", "-m", message])
    rev_parse(work_path, "HEAD", git_bin: git_bin)
  end

  @doc """
  Creates a local branch at `start_point` inside `repo_path`.
  """
  @spec create_branch(String.t(), String.t(), String.t(), keyword()) :: :ok
  def create_branch(repo_path, branch_name, start_point \\ "HEAD", opts \\ []) do
    git_bin = resolve_git_bin!(opts)
    git!(git_bin, ["-C", repo_path, "branch", branch_name, start_point])
    :ok
  end

  @doc """
  Adds a detached Git worktree at `worktree_path` checked out at `ref`.
  Supports either a bare repo (`--git-dir`) or a standard working repo (`-C`).
  """
  @spec add_worktree(String.t(), String.t(), String.t(), keyword()) :: {:ok, String.t()}
  def add_worktree(repo_path, worktree_path, ref, opts \\ []) do
    git_bin = resolve_git_bin!(opts)
    File.mkdir_p!(Path.dirname(worktree_path))

    args =
      if Keyword.get(opts, :bare, false) do
        ["--git-dir", repo_path, "worktree", "add", "--detach", worktree_path, ref]
      else
        ["-C", repo_path, "worktree", "add", "--detach", worktree_path, ref]
      end

    git!(git_bin, args)
    {:ok, worktree_path}
  end

  @doc """
  Force-removes a Git worktree and prunes stale administrative metadata.
  """
  @spec remove_worktree(String.t(), String.t(), keyword()) :: :ok
  def remove_worktree(repo_path, worktree_path, opts \\ []) do
    git_bin = resolve_git_bin!(opts)

    prefix =
      if Keyword.get(opts, :bare, false) do
        ["--git-dir", repo_path]
      else
        ["-C", repo_path]
      end

    git!(git_bin, prefix ++ ["worktree", "remove", "--force", worktree_path])
    git!(git_bin, prefix ++ ["worktree", "prune"])
    :ok
  end

  @doc """
  Resolves a Git ref to its full immutable 40/64-char commit SHA.
  """
  @spec rev_parse(String.t(), String.t(), keyword()) :: {:ok, String.t()}
  def rev_parse(repo_path, ref, opts \\ []) do
    git_bin = resolve_git_bin!(opts)

    args =
      if Keyword.get(opts, :bare, false) do
        ["--git-dir", repo_path, "rev-parse", "--verify", ref]
      else
        ["-C", repo_path, "rev-parse", "--verify", ref]
      end

    sha = git!(git_bin, args) |> String.trim()
    {:ok, sha}
  end

  @doc """
  Cleans up all temporary directories created by `create_repo/1` or `create_bug_fixture/1`.
  """
  @spec cleanup(%{root_dir: String.t()} | String.t()) :: :ok
  def cleanup(%{root_dir: root_dir}), do: cleanup(root_dir)

  def cleanup(root_dir) when is_binary(root_dir) do
    File.rm_rf!(root_dir)
    :ok
  end

  defp resolve_git_bin!(opts) do
    case Keyword.get(opts, :git_bin) do
      bin when is_binary(bin) ->
        bin

      _ ->
        {:ok, bin} = Preflight.git_executable()
        bin
    end
  end

  defp git!(git_bin, args) do
    env = [
      {"GIT_TERMINAL_PROMPT", "0"},
      {"GIT_CONFIG_NOSYSTEM", "1"},
      {"GIT_AUTHOR_NAME", "Beam Fixture"},
      {"GIT_AUTHOR_EMAIL", "fixture@beam.local"},
      {"GIT_AUTHOR_DATE", "2026-01-01T00:00:00Z"},
      {"GIT_COMMITTER_NAME", "Beam Fixture"},
      {"GIT_COMMITTER_EMAIL", "fixture@beam.local"},
      {"GIT_COMMITTER_DATE", "2026-01-01T00:00:00Z"},
      {"LC_ALL", "C"}
    ]

    case System.cmd(git_bin, @base_git_args ++ args, env: env, stderr_to_stdout: true) do
      {output, 0} ->
        output

      {output, status} ->
        raise "git #{Enum.join(args, " ")} failed (exit #{status}): #{output}"
    end
  end
end
