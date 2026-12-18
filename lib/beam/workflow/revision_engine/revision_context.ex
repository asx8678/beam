defmodule Beam.Workflow.RevisionEngine.RevisionContext do
  @moduledoc false

  alias Beam.Events
  alias Beam.Redactor
  alias Beam.Sandbox.Runner, as: SandboxRunner
  alias Beam.Workflow.ProposalSchema

  def default_effort_for_planner("haiku_max"), do: "max"

  def default_effort_for_planner("opus_5_5"), do: "low"

  def default_effort_for_planner(_), do: "default"

  def resolve_revision_kind(opts, based_on) do
    case Keyword.get(opts, :kind) do
      k when k in ["initial", "amendment", "user_correction", "system_replan"] -> k
      k when k in [:initial, :amendment, :user_correction, :system_replan] -> Atom.to_string(k)
      _ -> if(based_on == 0, do: "initial", else: "amendment")
    end
  end

  def extract_based_on_revision(raw, fallback) when is_map(raw) do
    case Map.get(raw, :based_on_revision) || Map.get(raw, "based_on_revision") do
      n when is_integer(n) and n >= 0 -> n
      _ -> fallback
    end
  end

  def extract_based_on_revision(json, fallback) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> extract_based_on_revision(map, fallback)
      _ -> fallback
    end
  end

  def extract_based_on_revision(_, fallback), do: fallback

  def maybe_probe_runner_capabilities_outside_tx(raw_proposal, opts) do
    needs_probe? =
      case ProposalSchema.parse(raw_proposal) do
        {:ok, %{operations: ops}} ->
          Enum.any?(ops, fn op -> op["op"] in ["request_verification", "request_test_access"] end)

        _ ->
          false
      end

    if needs_probe? do
      try do
        SandboxRunner.capabilities(Keyword.get(opts, :runner_opts, []))
      rescue
        _ -> nil
      catch
        :exit, _ -> nil
      end
    else
      nil
    end
  end

  def encode_raw_proposal(raw) when is_binary(raw) do
    case Jason.decode(raw) do
      {:ok, decoded} -> decoded |> Redactor.redact() |> Jason.encode!()
      _ -> Jason.encode!(%{"raw" => Redactor.redact(raw)})
    end
  end

  def encode_raw_proposal(raw) when is_map(raw) do
    raw |> Redactor.redact() |> Jason.encode!()
  end

  def encode_raw_proposal(other), do: Jason.encode!(%{"raw" => inspect(other)})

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

  def maybe_put_kw(kw, _key, nil), do: kw

  def maybe_put_kw(kw, key, val), do: Keyword.put(kw, key, val)

  def fetch_str(map, key, default) do
    val =
      Map.get(map, key) ||
        try do
          Map.get(map, String.to_existing_atom(key))
        rescue
          ArgumentError -> nil
        end

    case val do
      s when is_binary(s) -> s
      a when is_atom(a) and not is_nil(a) -> Atom.to_string(a)
      _ -> default
    end
  end

  def fetch_list(map, key) do
    val =
      Map.get(map, key) ||
        try do
          Map.get(map, String.to_existing_atom(key))
        rescue
          ArgumentError -> nil
        end

    if is_list(val), do: val, else: []
  end
end
