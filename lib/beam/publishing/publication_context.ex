defmodule Beam.Publishing.PublicationContext do
  @moduledoc false

  alias Beam.Events
  alias Beam.Redactor

  def resolve_target_branch(project, run, params) do
    fetch_str(params, :target_branch) ||
      fetch_str(params, :head_branch) ||
      "#{project.safe_publish_branch_prefix || "beam/"}run-#{String.slice(run.id, 0, 8)}"
  end

  def default_pr_body(run, candidate_sha) do
    "Automated draft PR for Beam run `#{run.id}`.\n\nCandidate commit: `#{candidate_sha}`\nGoal: #{Redactor.redact(run.goal)}"
  end

  def extract_publisher_opts(opts) do
    base = Keyword.get(opts, :publisher_opts, [])

    base
    |> maybe_put_kw(
      :adapter,
      Keyword.get(opts, :publisher_adapter) || Keyword.get(opts, :adapter)
    )
    |> maybe_put_kw(:server, Keyword.get(opts, :provider_server) || Keyword.get(opts, :server))
  end

  def record_receipt!(
        repo,
        scope_key,
        request_id,
        run_id,
        actor,
        command_name,
        payload_digest,
        outcome,
        result_map
      ) do
    case Events.record_command_receipt(
           scope_key,
           request_id,
           command_name,
           result_map,
           repo: repo,
           run_id: run_id,
           actor: actor.id,
           payload_digest: payload_digest,
           outcome: outcome
         ) do
      {:ok, receipt} -> receipt
      {:replayed, receipt} -> receipt
      {:error, reason} -> repo.rollback(reason)
    end
  end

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

  def maybe_append(list, true, item), do: list ++ [item]

  def maybe_append(list, false, _item), do: list

  defp maybe_put_kw(kw, _key, nil), do: kw

  defp maybe_put_kw(kw, key, val), do: Keyword.put(kw, key, val)

  def decode_json_list(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> list
      _ -> []
    end
  end

  def decode_json_list(_), do: []

  def decode_json_map(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  def decode_json_map(_), do: %{}

  def fetch_str(map, key) when is_map(map) and is_atom(key) do
    val =
      case Map.fetch(map, key) do
        {:ok, v} when not is_nil(v) -> v
        _ -> Map.get(map, Atom.to_string(key))
      end

    case val do
      s when is_binary(s) ->
        trimmed = String.trim(s)
        if trimmed == "", do: nil, else: trimmed

      _ ->
        nil
    end
  end

  def fetch_str(_, _), do: nil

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
end
