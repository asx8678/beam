defmodule Beam.Approvals.Persistence do
  @moduledoc false

  import Ecto.Query
  alias Beam.Scheduler

  def run_in_immediate_tx(repo, fun) do
    if repo.in_transaction?() do
      fun.()
    else
      case repo.transaction(
             fn ->
               case fun.() do
                 {:ok, val} -> val
                 {:error, reason} -> repo.rollback(reason)
               end
             end,
             mode: :immediate
           ) do
        {:ok, val} -> {:ok, val}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  def safe_kick_scheduler(run_id, repo, opts) when is_binary(run_id) do
    scheduler_server = Keyword.get(opts, :scheduler_server, Scheduler)
    explicit_server? = Keyword.has_key?(opts, :scheduler_server)

    should_kick_scheduler? =
      case Keyword.fetch(opts, :kick_scheduler) do
        {:ok, flag} -> flag == true
        :error -> explicit_server? or not sandbox_or_dynamic_repo?(repo)
      end

    if should_kick_scheduler? and server_alive?(scheduler_server) do
      Scheduler.kick(run_id, scheduler_server)
    end

    should_kick_run_server? =
      case Keyword.fetch(opts, :kick_run_server) do
        {:ok, flag} -> flag == true
        :error -> true
      end

    if should_kick_run_server? and Code.ensure_loaded?(Beam.Runs.RunServer) and
         function_exported?(Beam.Runs.RunServer, :kick, 1) do
      Beam.Runs.RunServer.kick(run_id)
    end

    :ok
  rescue
    _ -> :ok
  end

  defp server_alive?(pid) when is_pid(pid), do: Process.alive?(pid)

  defp server_alive?(name) when is_atom(name), do: not is_nil(Process.whereis(name))

  defp server_alive?(_), do: false

  defp sandbox_or_dynamic_repo?(repo) do
    pool =
      if function_exported?(repo, :config, 0) do
        Keyword.get(repo.config(), :pool)
      else
        nil
      end

    dynamic? =
      function_exported?(repo, :get_dynamic_repo, 0) and is_pid(repo.get_dynamic_repo())

    pool == Ecto.Adapters.SQL.Sandbox or dynamic?
  end

  def capture_dynamic_repo(repo) do
    if function_exported?(repo, :get_dynamic_repo, 0) do
      case repo.get_dynamic_repo() do
        pid when is_pid(pid) -> pid
        _ -> nil
      end
    else
      nil
    end
  end

  def with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  def with_optional_dynamic_repo(repo, dynamic_pid, fun) do
    prev = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(prev)
    end
  end

  def maybe_filter_run(query, :all), do: query

  def maybe_filter_run(query, nil), do: query

  def maybe_filter_run(query, run_id) when is_binary(run_id),
    do: where(query, [d], d.run_id == ^run_id)

  def maybe_filter_status(query, nil), do: query

  def maybe_filter_status(query, list) when is_list(list),
    do: where(query, [d], d.status in ^list)

  def maybe_filter_status(query, status) when is_binary(status),
    do: where(query, [d], d.status == ^status)

  def maybe_filter_field(query, _field, nil), do: query

  def maybe_filter_field(query, field, val), do: where(query, [d], field(d, ^field) == ^val)

  def maybe_filter_candidate_not(query, nil), do: query

  def maybe_filter_candidate_not(query, sha) when is_binary(sha),
    do: where(query, [d], d.candidate_commit_sha != ^sha)

  def maybe_filter_policy_lt(query, nil), do: query

  def maybe_filter_policy_lt(query, ver) when is_integer(ver),
    do: where(query, [d], d.policy_version < ^ver)

  def maybe_limit(query, nil), do: query

  def maybe_limit(query, n) when is_integer(n) and n > 0, do: limit(query, ^n)
end
