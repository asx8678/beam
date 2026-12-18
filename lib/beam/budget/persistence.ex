defmodule Beam.Budget.Persistence do
  @moduledoc false

  alias Beam.Events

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

  def unwrap_and_broadcast(repo, broadcast?, {:ok, {value, events}}) do
    maybe_broadcast(repo, broadcast?, events)
    {:ok, value}
  end

  def unwrap_and_broadcast(_repo, _broadcast?, {:error, reason}), do: {:error, reason}

  def maybe_broadcast(repo, true, events) when is_list(events) and events != [] do
    # Never broadcast while inside an outer uncommitted transaction!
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

  def maybe_put_opt(map, _key, nil), do: map

  def maybe_put_opt(map, key, val), do: Map.put(map, key, val)

  def fetch_val(map, key) when is_atom(key) do
    case Map.fetch(map, key) do
      {:ok, val} -> val
      :error -> Map.get(map, Atom.to_string(key))
    end
  end

  def fetch_str(map, key, default) do
    case fetch_val(map, key) do
      val when is_binary(val) -> val
      val when is_atom(val) and not is_nil(val) -> Atom.to_string(val)
      _ -> default
    end
  end

  def fetch_int(map, key, default) do
    case fetch_val(map, key) do
      val when is_integer(val) -> val
      _ -> default
    end
  end

  def fetch_bool(map, key) do
    fetch_val(map, key) in [true, 1, "true"]
  end
end
