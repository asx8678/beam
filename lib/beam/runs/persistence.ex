defmodule Beam.Runs.Persistence do
  @moduledoc false

  import Ecto.Query
  alias Beam.Events
  alias Beam.Schemas.Project
  alias Beam.Schemas.Run
  @active_statuses Run.active_statuses()

  def fetch_project(repo, id) when is_binary(id) do
    case repo.get(Project, id) do
      %Project{} = project -> {:ok, project}
      nil -> {:error, :project_not_found}
    end
  end

  def fetch_project(_repo, _), do: {:error, :project_not_found}

  def validate_mode_and_goal(mode, goal) do
    cond do
      mode not in Run.modes() -> {:error, {:invalid_mode, mode}}
      not is_binary(goal) or String.trim(goal) == "" -> {:error, :missing_goal}
      true -> :ok
    end
  end

  def find_any_active_run(repo) do
    Run
    |> where([r], r.status in ^@active_statuses)
    |> order_by([r], desc: r.inserted_at)
    |> limit(1)
    |> repo.one()
  end

  def maybe_filter_eq(query, _field, nil), do: query

  def maybe_filter_eq(query, field, val), do: where(query, [r], field(r, ^field) == ^val)

  def maybe_limit(query, nil), do: query

  def maybe_limit(query, n) when is_integer(n) and n > 0, do: limit(query, ^n)

  def sanitize_key(name) do
    name
    |> to_string()
    |> String.downcase()
    |> String.replace(~r/[^a-z0-9_-]+/, "_")
    |> String.slice(0, 48)
  end

  def run_in_immediate_tx(repo, fun) do
    if repo.in_transaction?() do
      fun.()
    else
      case repo.transaction(
             fn ->
               case fun.() do
                 {:ok, val} -> {:ok, val}
                 {:error, reason} -> repo.rollback(reason)
               end
             end,
             mode: :immediate
           ) do
        {:ok, {:ok, val}} -> {:ok, val}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  def maybe_broadcast(repo, true, events) when is_list(events) and events != [] do
    if not repo.in_transaction?() do
      Events.broadcast_after_commit(events)
    end

    :ok
  end

  def maybe_broadcast(_repo, _broadcast?, _events), do: :ok

  def with_optional_dynamic_repo(_repo, nil, fun), do: fun.()

  def with_optional_dynamic_repo(repo, dynamic_pid, fun) do
    previous = repo.get_dynamic_repo()
    repo.put_dynamic_repo(dynamic_pid)

    try do
      fun.()
    after
      repo.put_dynamic_repo(previous)
    end
  end
end
