defmodule Beam.Connectors.FakeAzureDevOps.Store do
  @moduledoc false
  alias Beam.Connectors.FakeAzureDevOps.Fixtures
  alias Beam.Connectors.Source
  alias Beam.Connectors.Source.FetchSpec
  alias Beam.Redactor
  @table :beam_fake_ado_state
  @default_secret "ado_mock_pat_9f8e7d6c5b4a3210_internal_only"

  def record_fetch_call(%FetchSpec{} = spec, key, action_id) do
    :ets.update_counter(@table, :total_fetches, {2, 1}, {:total_fetches, 0})
    :ets.update_counter(@table, {:key_fetches, key}, {2, 1}, {{:key_fetches, key}, 0})

    call_record = %{
      external_action_id: action_id,
      connector: spec.connector,
      organization: spec.organization,
      project: spec.project,
      repository: spec.repository,
      commit_sha: spec.commit_sha,
      path: spec.path,
      request_url: Fixtures.build_ado_url(spec),
      called_at: DateTime.utc_now()
    }

    existing =
      case :ets.lookup(@table, :calls) do
        [{:calls, list}] -> list
        _ -> []
      end

    :ets.insert(@table, {:calls, [call_record | existing]})
    :ok
  end

  def consume_or_peek_fault(opts) do
    case Keyword.fetch(opts, :fault) do
      {:ok, fault} ->
        fault

      :error ->
        case :ets.lookup(@table, :fault) do
          [{:fault, nil}] ->
            nil

          [{:fault, fault}] ->
            :ets.insert(@table, {:fault, nil})
            fault

          _ ->
            nil
        end
    end
  end

  def read_receipt_file(path) do
    case File.read(path) do
      {:ok, raw} -> {:ok, raw}
      {:error, :enoent} -> {:error, :receipt_not_found}
      {:error, reason} -> {:error, reason}
    end
  end

  def read_regular_fixture_file(path) do
    case File.lstat(path) do
      {:ok, %File.Stat{type: :regular}} ->
        case File.read(path) do
          {:ok, raw} -> {:ok, raw}
          {:error, reason} -> {:error, {:fixture_unreadable, reason}}
        end

      {:ok, %File.Stat{type: other}} ->
        {:error, {:fixture_not_regular_file, other}}

      {:error, reason} ->
        {:error, {:fixture_unreadable, reason}}
    end
  end

  def verify_receipt_action_id(decoded, external_action_id) do
    if Map.get(decoded, "external_action_id") == external_action_id do
      :ok
    else
      {:error, :external_action_id_mismatch}
    end
  end

  def verify_canonical_fixture_path(fixtures_dir, fixture_path, expected_sha) do
    expected_path = Path.join(Path.expand(fixtures_dir), expected_sha)

    if Path.expand(fixture_path) == expected_path do
      {:ok, expected_path}
    else
      {:error, :tampered_fixture_path}
    end
  end

  def verify_against_target_params(_spec, _expected_bytes, nil), do: :ok

  def verify_against_target_params(spec, expected_bytes, raw_params)
      when is_binary(raw_params) do
    case Jason.decode(raw_params) do
      {:ok, map} when is_map(map) -> verify_against_target_params(spec, expected_bytes, map)
      _ -> {:error, :invalid_target_params}
    end
  end

  def verify_against_target_params(%FetchSpec{} = spec, expected_bytes, params)
      when is_map(params) do
    resource_source =
      Map.get(params, "resource_canonical") ||
        Map.get(params, :resource_canonical) ||
        Map.get(params, "resource") ||
        Map.get(params, :resource) ||
        params

    with {:ok, expected_spec} <- Source.normalize_spec(resource_source) do
      receipt_canon = Source.canonical_resource(spec)
      expected_canon = Source.canonical_resource(expected_spec)

      target_max_bytes =
        case Map.get(params, "max_bytes") || Map.get(params, :max_bytes) do
          n when is_integer(n) and n > 0 -> min(n, Source.hard_max_bytes())
          _ -> expected_spec.max_bytes
        end

      target_format =
        case Map.get(params, "expected_format") || Map.get(params, :expected_format) do
          nil -> nil
          :json -> :json
          "json" -> :json
          :text -> :text
          "text" -> :text
          other -> {:invalid, other}
        end

      cond do
        receipt_canon != expected_canon ->
          {:error, :target_params_resource_mismatch}

        expected_bytes > target_max_bytes or spec.max_bytes > Source.hard_max_bytes() ->
          {:error, :target_params_max_bytes_exceeded}

        not is_nil(target_format) and target_format != spec.expected_format ->
          {:error, :target_params_format_mismatch}

        true ->
          :ok
      end
    else
      {:error, _} -> {:error, :invalid_target_params}
    end
  end

  def verify_against_target_params(_spec, _expected_bytes, _other),
    do: {:error, :invalid_target_params}

  def spec_from_receipt(%{"resource_canonical" => res} = decoded) when is_map(res) do
    res
    |> Map.put("expected_format", Map.get(decoded, "expected_format"))
    |> Map.put("max_bytes", Map.get(decoded, "max_bytes"))
    |> Map.put("external_action_id", Map.get(decoded, "external_action_id"))
    |> Source.normalize_spec()
  end

  def spec_from_receipt(_), do: {:error, :missing_resource_canonical}

  def receipt_file_path(fixtures_dir, external_action_id) do
    safe_id = String.replace(external_action_id, ~r/[^A-Za-z0-9._-]/, "_")
    Path.join([fixtures_dir, "receipts", "#{safe_id}.json"])
  end

  def fixture_key(%FetchSpec{} = spec) do
    {spec.organization, spec.project, spec.repository, spec.commit_sha, spec.path}
  end

  def lookup_key_count(key) do
    case :ets.lookup(@table, {:key_fetches, key}) do
      [{{:key_fetches, ^key}, count}] -> count
      _ -> 0
    end
  end

  def current_secret do
    case :ets.lookup(@table, :secret) do
      [{:secret, secret}] when is_binary(secret) -> secret
      _ -> @default_secret
    end
  end

  def sha256_hex(binary) do
    :crypto.hash(:sha256, binary) |> Base.encode16(case: :lower)
  end

  def generate_action_id do
    "ado_fetch_#{System.unique_integer([:positive, :monotonic])}_#{:crypto.strong_rand_bytes(6) |> Base.encode16(case: :lower)}"
  end

  def ensure_initialized do
    ensure_table()

    if :ets.lookup(@table, :secret) == [] do
      :ets.insert(@table, {:secret, @default_secret})
      Redactor.register_secret(@default_secret)
    end

    if :ets.lookup(@table, :total_fetches) == [] do
      :ets.insert(@table, {:total_fetches, 0})
    end

    if :ets.lookup(@table, :calls) == [] do
      :ets.insert(@table, {:calls, []})
    end

    :ok
  end

  def ensure_table do
    case :ets.whereis(@table) do
      :undefined ->
        try do
          :ets.new(@table, [:named_table, :public, :set, read_concurrency: true])
        rescue
          ArgumentError -> @table
        end

      tid ->
        tid
    end
  end
end
