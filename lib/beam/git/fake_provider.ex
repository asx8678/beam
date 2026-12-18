defmodule Beam.Git.FakeProvider do
  @moduledoc """
  Deterministic ETS/GenServer mock implementing `Beam.Git.Publisher`.

  Supports both:
  - Isolated per-test instances (`{:ok, provider} = FakeProvider.start_link(name: nil)`
    passed via `opts: [server: provider]`), and
  - Default lazily-initialized named ETS state when called directly without
    `:server`.

  Tracks `push_count`, `create_pr_count`, `find_pr_count`, pushed branches, and
  PRs indexed by BOTH `idempotency_key` AND `{repo, head_branch, head_sha}`.

  Supported failure injections:
  - `:crash_after_pr_accept` (persists PR #N & increments `create_pr_count` FIRST,
    clears the one-shot fault, then exits caller before SQLite commit!)
  - `:push_conflict`
  - `:provider_timeout`
  - `:prod_automation_detected`
  """

  use GenServer

  @behaviour Beam.Git.Publisher

  alias Beam.Git.Publisher
  alias Beam.Git.Publisher.PRIdentity

  @default_table :beam_git_fake_provider_default

  defstruct [:table]

  # ---------------------------------------------------------------------------
  # Lifecycle & State Helpers
  # ---------------------------------------------------------------------------

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    gs_opts = if name, do: [name: name], else: []
    GenServer.start_link(__MODULE__, opts, gs_opts)
  end

  @impl true
  def init(opts) do
    table = :ets.new(:beam_git_fake_provider, [:set, :public, read_concurrency: true])
    init_table(table, Keyword.get(opts, :start_pr_number, 42))
    {:ok, %__MODULE__{table: table}}
  end

  @impl true
  def handle_call(:table, _from, state) do
    {:reply, state.table, state}
  end

  @doc """
  Resets all stored PRs, pushed branches, counters, and faults on `server`
  (defaults to the shared table or registered `Beam.Git.FakeProvider`).
  """
  @spec reset(GenServer.server() | nil, keyword()) :: :ok
  def reset(server \\ nil, opts \\ []) do
    table = resolve_table(server)
    :ets.delete_all_objects(table)
    init_table(table, Keyword.get(opts, :start_pr_number, 42))
    :ok
  end

  @doc """
  Injects a failure mode for testing:
  - `:crash_after_pr_accept` (or `{:crash_after_pr_accept, :exit | :kill | :error}`)
  - `:push_conflict`
  - `:provider_timeout`
  - `:prod_automation_detected`

  Options:
  - `:server` - isolated `FakeProvider` PID/name (default shared store)
  - `:once` - whether the fault auto-clears after firing once (default `true`)
  """
  @spec inject_fault(atom() | tuple(), keyword()) :: :ok
  def inject_fault(fault, opts \\ []) when is_list(opts) do
    table = resolve_table(Keyword.get(opts, :server))
    once? = Keyword.get(opts, :once, true)
    :ets.insert(table, {{:fault, fault_key(fault)}, %{spec: fault, once: once?}})
    :ok
  end

  @doc """
  Clears all injected faults.
  """
  @spec clear_faults(GenServer.server() | nil) :: :ok
  def clear_faults(server \\ nil) do
    table = resolve_table(server)

    table
    |> :ets.tab2list()
    |> Enum.each(fn
      {{:fault, _} = key, _} -> :ets.delete(table, key)
      _ -> :ok
    end)

    :ok
  end

  @spec push_count(GenServer.server() | nil) :: non_neg_integer()
  def push_count(server \\ nil), do: get_counter(resolve_table(server), :push_count)

  @spec create_pr_count(GenServer.server() | nil) :: non_neg_integer()
  def create_pr_count(server \\ nil), do: get_counter(resolve_table(server), :create_pr_count)

  @spec find_pr_count(GenServer.server() | nil) :: non_neg_integer()
  def find_pr_count(server \\ nil), do: get_counter(resolve_table(server), :find_pr_count)

  @spec list_prs(GenServer.server() | nil) :: [PRIdentity.t()]
  def list_prs(server \\ nil) do
    table = resolve_table(server)

    table
    |> :ets.tab2list()
    |> Enum.flat_map(fn
      {{:pr_id, _id}, %PRIdentity{} = pr} -> [pr]
      _ -> []
    end)
    |> Enum.sort_by(& &1.number)
  end

  @spec pushed_branches(GenServer.server() | nil) :: map()
  def pushed_branches(server \\ nil) do
    table = resolve_table(server)

    table
    |> :ets.tab2list()
    |> Enum.reduce(%{}, fn
      {{:branch, repo, branch}, info}, acc -> Map.put(acc, {repo, branch}, info)
      _, acc -> acc
    end)
  end

  @spec stats(GenServer.server() | nil) :: map()
  def stats(server \\ nil) do
    %{
      push_count: push_count(server),
      create_pr_count: create_pr_count(server),
      find_pr_count: find_pr_count(server),
      pr_count: length(list_prs(server))
    }
  end

  # ---------------------------------------------------------------------------
  # Beam.Git.Publisher Callbacks
  # ---------------------------------------------------------------------------

  @impl Beam.Git.Publisher
  def find_existing_pr(repo, criteria, opts \\ []) when is_map(criteria) and is_list(opts) do
    table = resolve_table(Keyword.get(opts, :server))
    bump_counter(table, :find_pr_count)

    case pop_fault(table, :provider_timeout) do
      {:fault, _} ->
        {:error, :provider_timeout}

      :none ->
        repo_key = normalize_repo(repo)
        idem_key = fetch(criteria, :idempotency_key)
        head_branch = fetch(criteria, :head_branch)
        head_sha = fetch(criteria, :head_sha)
        base_branch = fetch(criteria, :base_branch)

        found =
          lookup_by_idem_key(table, idem_key) ||
            lookup_by_head(table, repo_key, head_branch, head_sha)

        case found do
          %PRIdentity{} = pr ->
            cond do
              is_binary(head_sha) and head_sha != "" and pr.head_sha != head_sha ->
                {:ok, :not_found}

              is_binary(base_branch) and base_branch != "" and pr.base_branch != base_branch ->
                {:ok, :not_found}

              true ->
                {:ok, pr}
            end

          nil ->
            {:ok, :not_found}
        end
    end
  end

  @impl Beam.Git.Publisher
  def push_branch(repo, push_spec, opts \\ []) when is_map(push_spec) and is_list(opts) do
    table = resolve_table(Keyword.get(opts, :server))

    cond do
      match?({:fault, _}, pop_fault(table, :prod_automation_detected)) ->
        {:error, :prod_automation_detected}

      match?({:fault, _}, pop_fault(table, :push_conflict)) ->
        {:error, :push_conflict}

      match?({:fault, _}, pop_fault(table, :provider_timeout)) ->
        {:error, :provider_timeout}

      true ->
        repo_key = normalize_repo(repo)
        remote_branch = fetch(push_spec, :remote_branch) || fetch(push_spec, :head_branch)
        head_sha = fetch(push_spec, :head_sha)

        if not is_binary(remote_branch) or remote_branch == "" or not is_binary(head_sha) or
             head_sha == "" do
          {:error, :invalid_push_spec}
        else
          bump_counter(table, :push_count)
          pushed_at = DateTime.utc_now()

          info = %{
            repo: repo_key,
            remote_branch: remote_branch,
            head_sha: head_sha,
            pushed_at: pushed_at
          }

          :ets.insert(table, {{:branch, repo_key, remote_branch}, info})
          {:ok, info}
        end
    end
  end

  @impl Beam.Git.Publisher
  def create_draft_pr(repo, pr_spec, opts \\ []) when is_map(pr_spec) and is_list(opts) do
    table = resolve_table(Keyword.get(opts, :server))
    draft? = fetch(pr_spec, :draft, true) != false

    cond do
      not draft? ->
        {:error, :draft_pr_required}

      match?({:fault, _}, pop_fault(table, :prod_automation_detected)) ->
        {:error, :prod_automation_detected}

      match?({:fault, _}, pop_fault(table, :provider_timeout)) ->
        {:error, :provider_timeout}

      true ->
        repo_key = normalize_repo(repo)
        head_branch = fetch(pr_spec, :head_branch)
        head_sha = fetch(pr_spec, :head_sha)
        base_branch = fetch(pr_spec, :base_branch, "main")
        title = fetch(pr_spec, :title, "Beam draft PR")
        idem_key = fetch(pr_spec, :idempotency_key)
        raw_body = fetch(pr_spec, :body, "")

        body =
          if is_binary(idem_key),
            do: Publisher.embed_idempotency_trailer(raw_body, idem_key),
            else: raw_body

        if not is_binary(head_branch) or head_branch == "" or not is_binary(head_sha) or
             head_sha == "" do
          {:error, :invalid_pr_spec}
        else
          number = next_pr_number(table)
          pr_id = "pr_#{number}"

          pr = %PRIdentity{
            id: pr_id,
            number: number,
            url: "https://fake-git.local/#{repo_key}/pull/#{number}",
            repo: repo_key,
            head_branch: head_branch,
            head_sha: head_sha,
            base_branch: base_branch,
            title: title,
            body: body,
            draft: true,
            idempotency_key: idem_key,
            status: "open",
            created_at: DateTime.utc_now()
          }

          # Persist PR and bump create_pr_count BEFORE evaluating :crash_after_pr_accept
          bump_counter(table, :create_pr_count)
          :ets.insert(table, {{:pr_id, pr_id}, pr})
          :ets.insert(table, {{:pr_head, repo_key, head_branch, head_sha}, pr_id})

          if is_binary(idem_key) and idem_key != "" do
            :ets.insert(table, {{:pr_idem, idem_key}, pr_id})
          end

          case pop_fault(table, :crash_after_pr_accept) do
            {:fault, :crash_after_pr_accept} ->
              exit({:crash_after_pr_accept, pr.number})

            {:fault, {:crash_after_pr_accept, :kill}} ->
              Process.exit(self(), :kill)

            {:fault, {:crash_after_pr_accept, :error}} ->
              {:error, {:crash_after_pr_accept, pr.number}}

            {:fault, {:crash_after_pr_accept, _}} ->
              exit({:crash_after_pr_accept, pr.number})

            :none ->
              {:ok, pr}
          end
        end
    end
  end

  # ---------------------------------------------------------------------------
  # Private ETS & Lookup Helpers
  # ---------------------------------------------------------------------------

  defp resolve_table(nil) do
    case Process.whereis(__MODULE__) do
      pid when is_pid(pid) -> GenServer.call(pid, :table, 5_000)
      nil -> ensure_default_table()
    end
  end

  defp resolve_table(pid) when is_pid(pid), do: GenServer.call(pid, :table, 5_000)

  defp resolve_table(name) when is_atom(name) do
    case Process.whereis(name) do
      pid when is_pid(pid) -> GenServer.call(pid, :table, 5_000)
      nil -> ensure_default_table()
    end
  end

  defp ensure_default_table do
    case :ets.whereis(@default_table) do
      :undefined ->
        try do
          tid = :ets.new(@default_table, [:named_table, :public, :set, read_concurrency: true])
          init_table(tid, 42)
          tid
        rescue
          ArgumentError -> @default_table
        end

      tid ->
        tid
    end
  end

  defp init_table(table, start_pr_number) do
    :ets.insert(table, {{:counter, :push_count}, 0})
    :ets.insert(table, {{:counter, :create_pr_count}, 0})
    :ets.insert(table, {{:counter, :find_pr_count}, 0})
    :ets.insert(table, {{:counter, :next_pr_number}, start_pr_number - 1})
    :ok
  end

  defp bump_counter(table, key) do
    :ets.update_counter(table, {:counter, key}, {2, 1}, {{:counter, key}, 0})
  end

  defp get_counter(table, key) do
    case :ets.lookup(table, {:counter, key}) do
      [{_, n}] -> n
      _ -> 0
    end
  end

  defp next_pr_number(table) do
    :ets.update_counter(
      table,
      {:counter, :next_pr_number},
      {2, 1},
      {{:counter, :next_pr_number}, 41}
    )
  end

  defp lookup_by_idem_key(_table, nil), do: nil
  defp lookup_by_idem_key(_table, ""), do: nil

  defp lookup_by_idem_key(table, idem_key) do
    case :ets.lookup(table, {:pr_idem, idem_key}) do
      [{_, pr_id}] -> fetch_pr_by_id(table, pr_id)
      _ -> nil
    end
  end

  defp lookup_by_head(_table, _repo, nil, _sha), do: nil
  defp lookup_by_head(_table, _repo, _branch, nil), do: nil

  defp lookup_by_head(table, repo_key, head_branch, head_sha) do
    case :ets.lookup(table, {:pr_head, repo_key, head_branch, head_sha}) do
      [{_, pr_id}] -> fetch_pr_by_id(table, pr_id)
      _ -> nil
    end
  end

  defp fetch_pr_by_id(table, pr_id) do
    case :ets.lookup(table, {:pr_id, pr_id}) do
      [{_, %PRIdentity{} = pr}] -> pr
      _ -> nil
    end
  end

  defp pop_fault(table, key) do
    case :ets.lookup(table, {:fault, key}) do
      [{_, %{spec: spec, once: true}}] ->
        :ets.delete(table, {:fault, key})
        {:fault, spec}

      [{_, %{spec: spec, once: false}}] ->
        {:fault, spec}

      _ ->
        :none
    end
  end

  defp fault_key({key, _}) when is_atom(key), do: key
  defp fault_key(key) when is_atom(key), do: key

  defp normalize_repo(repo) when is_binary(repo) do
    repo
    |> String.trim()
    |> String.trim_leading("/")
    |> String.replace(~r/^https?:\/\/[^\/]+\//, "")
    |> String.trim_trailing(".git")
  end

  defp normalize_repo(%{repo: repo}), do: normalize_repo(repo)
  defp normalize_repo(%{"repo" => repo}), do: normalize_repo(repo)
  defp normalize_repo(%{name: name}), do: normalize_repo(name)
  defp normalize_repo(%{"name" => name}), do: normalize_repo(name)
  defp normalize_repo(%{repo_url: url}), do: normalize_repo(url)
  defp normalize_repo(%{"repo_url" => url}), do: normalize_repo(url)
  defp normalize_repo(other), do: inspect(other)

  defp fetch(map, key, default \\ nil) when is_map(map) and is_atom(key) do
    str_key = Atom.to_string(key)

    cond do
      Map.has_key?(map, key) -> Map.get(map, key)
      Map.has_key?(map, str_key) -> Map.get(map, str_key)
      true -> default
    end
  end
end
