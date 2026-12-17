defmodule Beam.Git.Publisher.PRIdentity do
  @moduledoc """
  Confirmed provider identity of a draft pull request returned by
  `Beam.Git.Publisher` implementations (`find_existing_pr/3`, `create_draft_pr/3`).
  """

  defstruct [
    :id,
    :number,
    :url,
    :repo,
    :head_branch,
    :head_sha,
    :base_branch,
    :title,
    :body,
    :idempotency_key,
    :created_at,
    draft: true,
    status: "open"
  ]

  @type t :: %__MODULE__{
          id: String.t() | integer() | nil,
          number: integer() | nil,
          url: String.t() | nil,
          repo: String.t() | nil,
          head_branch: String.t() | nil,
          head_sha: String.t() | nil,
          base_branch: String.t() | nil,
          title: String.t() | nil,
          body: String.t() | nil,
          idempotency_key: String.t() | nil,
          created_at: DateTime.t() | nil,
          draft: boolean(),
          status: String.t() | atom()
        }
end

defmodule Beam.Git.Publisher do
  @moduledoc """
  Behaviour and configured adapter dispatcher for crash-safe, idempotent branch
  pushing and draft pull request publication.

  Callers MUST run `find_existing_pr/3` BEFORE `push_branch/3` and
  `create_draft_pr/3` on both initial publish and crash reconciliation so a
  crash after provider acceptance never opens duplicate PRs.
  """

  alias Beam.Git.Publisher.PRIdentity

  @type repo_ref :: String.t() | map()

  @callback find_existing_pr(repo_ref(), map(), keyword()) ::
              {:ok, PRIdentity.t()} | {:ok, :not_found} | {:error, term()}

  @callback push_branch(repo_ref(), map(), keyword()) ::
              {:ok, map()} | {:error, term()}

  @callback create_draft_pr(repo_ref(), map(), keyword()) ::
              {:ok, PRIdentity.t()} | {:error, term()}

  @doc """
  Resolves the configured Git publisher adapter module.

  Precedence:
  1. `opts[:adapter]`
  2. `Application.get_env(:beam, Beam.Git.Publisher)[:adapter]`
  3. `Application.get_env(:beam, :git_publisher, Beam.Git.FakeProvider)`
  """
  @spec adapter(keyword()) :: module()
  def adapter(opts \\ []) when is_list(opts) do
    Keyword.get(opts, :adapter) ||
      Application.get_env(:beam, __MODULE__, [])[:adapter] ||
      Application.get_env(:beam, :git_publisher, Beam.Git.FakeProvider)
  end

  @doc """
  Computes the deterministic 64-char hex publish idempotency key:
  `sha256("publish:\#{run_id}:\#{candidate_commit_sha}:\#{target_repo}:\#{base_branch}:\#{delivery_mode}")`.
  """
  @spec idempotency_key(String.t(), String.t(), String.t(), String.t(), String.t()) :: String.t()
  def idempotency_key(run_id, candidate_commit_sha, target_repo, base_branch, delivery_mode \\ "draft_pr")
      when is_binary(run_id) and is_binary(candidate_commit_sha) and is_binary(target_repo) and
             is_binary(base_branch) and is_binary(delivery_mode) do
    payload = "publish:#{run_id}:#{candidate_commit_sha}:#{target_repo}:#{base_branch}:#{delivery_mode}"
    :crypto.hash(:sha256, payload) |> Base.encode16(case: :lower)
  end

  @doc """
  Embeds the non-sensitive `Beam-Idempotency-Key` trailer in a PR body
  idempotently for crash-recovery reconciliation.
  """
  @spec embed_idempotency_trailer(String.t() | nil, String.t()) :: String.t()
  def embed_idempotency_trailer(body, key) when is_binary(key) do
    trailer = "Beam-Idempotency-Key: #{key}"
    base = (body || "") |> String.trim_trailing()

    cond do
      String.contains?(base, trailer) -> base
      base == "" -> trailer
      true -> base <> "\n\n" <> trailer
    end
  end

  @spec find_existing_pr(repo_ref(), map(), keyword()) ::
          {:ok, PRIdentity.t()} | {:ok, :not_found} | {:error, term()}
  def find_existing_pr(repo, criteria, opts \\ []) when is_map(criteria) and is_list(opts) do
    adapter(opts).find_existing_pr(repo, criteria, opts)
  end

  @spec push_branch(repo_ref(), map(), keyword()) :: {:ok, map()} | {:error, term()}
  def push_branch(repo, push_spec, opts \\ []) when is_map(push_spec) and is_list(opts) do
    adapter(opts).push_branch(repo, push_spec, opts)
  end

  @spec create_draft_pr(repo_ref(), map(), keyword()) :: {:ok, PRIdentity.t()} | {:error, term()}
  def create_draft_pr(repo, pr_spec, opts \\ []) when is_map(pr_spec) and is_list(opts) do
    adapter(opts).create_draft_pr(repo, pr_spec, opts)
  end
end
