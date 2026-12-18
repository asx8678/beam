defmodule Beam.Git.Worktree do
  @moduledoc """
  Conditional Git worktree isolation for `edit` tasks, path-reservation
  compliance verification (`git status --porcelain` + `git diff --name-status`
  + symlink-escape detection), bounded redacted dirty-diff capture, guarded CAS
  ref updates (`git update-ref <ref> <new_sha> <expected_old_sha>`), and
  worktree pruning/crash reconciliation.
  """

  @doc """
  Computes the deterministic worktree directory
  `<state_dir>/worktrees/<run_id>/<attempt_id>`.
  """
  @spec worktree_path(String.t(), String.t(), String.t()) :: {:ok, String.t()} | {:error, term()}
  defdelegate worktree_path(state_dir, run_id, attempt_id), to: Beam.Git.Worktree.Checkout

  @doc """
  Normalizes a repo-relative POSIX path for write reservations.

  Rejects empty paths, absolute paths, `..` traversal segments, NUL bytes, and
  `.git` control paths. Returns `"."` for repository root.
  """
  @spec normalize_path(String.t()) :: {:ok, String.t()} | {:error, term()}
  defdelegate normalize_path(raw), to: Beam.Git.Worktree.Checkout

  @doc """
  Returns true when `rel_path` falls within at least one normalized reserved
  path and is never a `.git` control file.
  """
  @spec path_within_reserved?(String.t(), [String.t()]) :: boolean()
  defdelegate path_within_reserved?(rel_path, normalized_reserved), to: Beam.Git.Worktree.Checkout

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
  defdelegate create(mirror_path, opts), to: Beam.Git.Worktree.Checkout

  @doc """
  Verifies that `HEAD` inside `worktree_path` still points strictly at
  `expected_base_sha` so pre-committed out-of-bounds history cannot bypass
  working-tree validation.
  """
  @spec verify_head_matches_base(String.t(), String.t(), keyword()) ::
          :ok | {:error, {:head_commit_mismatch, map()} | term()}
  defdelegate verify_head_matches_base(worktree_path, expected_base_sha, opts \\ []),
    to: Beam.Git.Worktree.Checkout

  @doc """
  Inspects `HEAD == base_commit_sha`, `git status --porcelain=v1 -z -uall`, and
  `git diff --name-status -z <base_sha>`, plus walks touched paths and parent
  directories for symlink escapes outside the worktree root or case-insensitive
  `.git`/`.gitmodules`/`.gitattributes` control-file tampering.
  """
  @spec validate_changes(String.t(), String.t(), [String.t()], keyword()) ::
          {:ok, %{changed_paths: [String.t()], reserved_paths: [String.t()]}}
          | {:error,
             {:path_reservation_violation, map()} | {:head_commit_mismatch, map()} | term()}
  defdelegate validate_changes(worktree_path, base_commit_sha, reserved_paths, opts \\ []),
    to: Beam.Git.Worktree.Checkout

  @doc """
  Validates path reservations and symlink boundaries, stages all verified
  changes, and commits them with Elixir-controlled author metadata and trailers.
  """
  @spec commit_verified_changes(String.t(), String.t(), [String.t()], keyword()) ::
          {:ok, String.t()} | {:error, term()}
  defdelegate commit_verified_changes(worktree_path, base_commit_sha, reserved_paths, opts \\ []),
    to: Beam.Git.Worktree.Checkout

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
  defdelegate capture_dirty_diff(worktree_path, opts \\ []), to: Beam.Git.Worktree.Checkout

  @doc """
  Atomically advances `ref_name` from `expected_old_sha` to `new_sha` via
  `git --git-dir <mirror_path> update-ref <ref_name> <new_sha> <expected_old_sha>`.

  Pass `""` (or a zero OID) for `expected_old_sha` to assert ref creation only.
  Returns `{:error, {:cas_mismatch, info}}` on stale OID conflict.
  """
  @spec update_ref_cas(String.t(), String.t(), String.t(), String.t(), keyword()) ::
          {:ok, %{ref: String.t(), old_sha: String.t(), new_sha: String.t()}}
          | {:error, {:cas_mismatch, map()} | term()}
  defdelegate update_ref_cas(mirror_path, ref_name, new_sha, expected_old_sha, opts \\ []),
    to: Beam.Git.Worktree.Checkout

  @doc """
  Clears any stale `index.lock`, force-removes `worktree_path`, prunes stale
  worktree metadata from `mirror_path`, and verifies `worktree_path` is gone.
  """
  @spec remove(String.t(), String.t(), keyword()) :: :ok | {:error, term()}
  defdelegate remove(mirror_path, worktree_path, opts \\ []), to: Beam.Git.Worktree.Checkout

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
  defdelegate reconcile_crashed_worktree(mirror_path, worktree_path, opts \\ []),
    to: Beam.Git.Worktree.Checkout
end
