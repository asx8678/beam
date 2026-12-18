defmodule Beam.Connectors.FakeAzureDevOps.Fixtures do
  @moduledoc false
  alias Beam.Connectors.FakeAzureDevOps.Store
  require Logger
  alias Beam.Connectors.Source
  alias Beam.Connectors.Source.FetchDescription
  alias Beam.Connectors.Source.FetchResult
  alias Beam.Connectors.Source.FetchSpec
  alias Beam.Redactor
  @table :beam_fake_ado_state
  @default_secret "ado_mock_pat_9f8e7d6c5b4a3210_internal_only"
  @api_version "7.1"
  @sha256_lower_regex ~r/\A[0-9a-f]{64}\z/

  # ---------------------------------------------------------------------------
  # Supervision & Test Control API
  # ---------------------------------------------------------------------------

  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, Beam.Connectors.FakeAzureDevOps)
    GenServer.start_link(Beam.Connectors.FakeAzureDevOps, opts, name: name)
  end

  def init(opts) do
    Store.ensure_initialized()

    if secret = Keyword.get(opts, :secret) do
      set_secret(secret)
    end

    {:ok, %{}}
  end

  def reset do
    Store.ensure_table()
    :ets.delete_all_objects(@table)
    :ets.insert(@table, {:secret, @default_secret})
    :ets.insert(@table, {:total_fetches, 0})
    :ets.insert(@table, {:calls, []})
    :ets.insert(@table, {:fault, nil})
    Redactor.register_secret(@default_secret)
    :ok
  end

  def set_secret(secret) when is_binary(secret) and byte_size(secret) >= 6 do
    Store.ensure_initialized()
    :ets.insert(@table, {:secret, secret})
    Redactor.register_secret(secret)
    :ok
  end

  def put_fixture(org, project, repo, commit_sha, path, content) when is_binary(content) do
    Store.ensure_initialized()

    with {:ok, spec} <-
           Source.normalize_spec(%{
             connector: "azure_devops",
             organization: org,
             project: project,
             repository: repo,
             commit_sha: commit_sha,
             path: path
           }) do
      key = Store.fixture_key(spec)
      :ets.insert(@table, {{:fixture, key}, content})
      :ok
    end
  end

  def put_fixture(spec_or_map, content) when is_binary(content) do
    Store.ensure_initialized()

    with {:ok, spec} <- Source.normalize_spec(spec_or_map) do
      :ets.insert(
        @table,
        {{:fixture, Store.fixture_key(spec)}, content}
      )

      :ok
    end
  end

  def inject_fault(fault) do
    Store.ensure_initialized()
    :ets.insert(@table, {:fault, fault})
    :ok
  end

  def clear_faults do
    Store.ensure_initialized()
    :ets.insert(@table, {:fault, nil})
    :ok
  end

  def fetch_count do
    Store.ensure_initialized()

    case :ets.lookup(@table, :total_fetches) do
      [{:total_fetches, count}] -> count
      _ -> 0
    end
  end

  def fetch_count({org, project, repo, commit_sha, path}) do
    Store.ensure_initialized()

    case Source.normalize_spec(%{
           organization: org,
           project: project,
           repository: repo,
           commit_sha: commit_sha,
           path: path
         }) do
      {:ok, spec} ->
        Store.lookup_key_count(Store.fixture_key(spec))

      _ ->
        0
    end
  end

  def fetch_count(spec_or_map) when is_map(spec_or_map) do
    Store.ensure_initialized()

    case Source.normalize_spec(spec_or_map) do
      {:ok, spec} ->
        Store.lookup_key_count(Store.fixture_key(spec))

      _ ->
        0
    end
  end

  def calls do
    Store.ensure_initialized()

    case :ets.lookup(@table, :calls) do
      [{:calls, entries}] -> Enum.reverse(entries)
      _ -> []
    end
  end

  # ---------------------------------------------------------------------------
  # Beam.Connectors.Source Behaviour Implementation
  # ---------------------------------------------------------------------------

  def describe_request(spec_or_map) do
    Store.ensure_initialized()

    with {:ok, spec} <- Source.normalize_spec(spec_or_map) do
      short_sha = String.slice(spec.commit_sha, 0, 7)
      canonical = Source.canonical_resource(spec)

      exact_operation =
        "The Elixir connector reads `#{spec.path}` from organization `#{spec.organization}`, " <>
          "project `#{spec.project}`, repository `#{spec.repository}`, " <>
          "commit `#{short_sha}` (#{spec.commit_sha})."

      what_leaves_machine =
        "The connector sends the organization, project, repository, revision and file path " <>
          "to Azure DevOps and authenticates separately. No test logs or source code are uploaded."

      what_test_receives =
        "One read-only fixture. No token, repository access or external connection."

      {:ok,
       %FetchDescription{
         connector: spec.connector,
         action_type: "read_file",
         resource_canonical: canonical,
         exact_operation: exact_operation,
         what_leaves_machine: what_leaves_machine,
         what_test_receives: what_test_receives,
         short_commit_sha: short_sha,
         full_commit_sha: spec.commit_sha,
         request_url: build_ado_url(spec)
       }}
    end
  end

  def validate_payload(payload, spec_or_map) when is_binary(payload) do
    with {:ok, spec} <- Source.normalize_spec(spec_or_map) do
      byte_size = byte_size(payload)
      effective_max = min(spec.max_bytes, Source.hard_max_bytes())

      cond do
        byte_size > effective_max ->
          {:error, {:payload_too_large, %{actual_bytes: byte_size, max_bytes: effective_max}}}

        not String.valid?(payload) ->
          {:error, :invalid_utf8_payload}

        spec.expected_format == :json ->
          case Jason.decode(payload) do
            {:ok, _decoded} ->
              {:ok,
               %{
                 format: :json,
                 byte_size: byte_size,
                 content_sha256: Store.sha256_hex(payload)
               }}

            {:error, decode_error} ->
              {:error,
               {:invalid_json_payload, decode_error |> Exception.message() |> Redactor.redact()}}
          end

        true ->
          {:ok,
           %{
             format: :text,
             byte_size: byte_size,
             content_sha256: Store.sha256_hex(payload)
           }}
      end
    end
  end

  def validate_payload(_payload, _spec), do: {:error, :invalid_payload_type}

  def fetch_pinned(spec_or_map, opts \\ []) do
    Store.ensure_initialized()

    with {:ok, spec} <- Source.normalize_spec(spec_or_map) do
      key = Store.fixture_key(spec)

      fixtures_dir =
        Keyword.get(opts, :fixtures_dir) || spec.fixtures_dir || Source.default_fixtures_dir()

      action_id =
        Keyword.get(opts, :external_action_id) || spec.external_action_id ||
          Store.generate_action_id()

      # Record the external read attempt (secret-free) before inspecting payload
      Store.record_fetch_call(spec, key, action_id)

      # Ensure internal secret is registered with Redactor prior to any logging/error handling
      secret = Store.current_secret()
      Redactor.register_secret(secret)

      fault = Store.consume_or_peek_fault(opts)

      case resolve_raw_payload(key, fault, secret) do
        {:ok, raw_payload} ->
          with {:ok, validated} <- validate_payload(raw_payload, spec),
               {:ok, result} <-
                 persist_fixture_and_receipt(
                   spec,
                   action_id,
                   fixtures_dir,
                   raw_payload,
                   validated
                 ) do
            maybe_trigger_post_fetch_crash(fault, result)
            {:ok, result}
          end

        {:error, reason} ->
          {:error, Redactor.redact(reason)}
      end
    end
  end

  def reconcile_receipt(external_action_id, opts \\ []) when is_binary(external_action_id) do
    Store.ensure_initialized()

    fixtures_dir =
      (Keyword.get(opts, :fixtures_dir) || Source.default_fixtures_dir())
      |> Path.expand()

    receipt_path =
      Store.receipt_file_path(fixtures_dir, external_action_id)

    target_params = Keyword.get(opts, :target_params)

    with {:ok, raw_receipt} <-
           Store.read_receipt_file(receipt_path),
         {:ok, decoded} <- Jason.decode(raw_receipt),
         :ok <-
           Store.verify_receipt_action_id(
             decoded,
             external_action_id
           ),
         {:ok, spec} <- Store.spec_from_receipt(decoded),
         fixture_path when is_binary(fixture_path) <- Map.get(decoded, "fixture_path"),
         expected_sha when is_binary(expected_sha) <- Map.get(decoded, "content_sha256"),
         true <- Regex.match?(@sha256_lower_regex, expected_sha),
         expected_bytes when is_integer(expected_bytes) and expected_bytes >= 0 <-
           Map.get(decoded, "byte_size"),
         {:ok, canonical_fixture_path} <-
           Store.verify_canonical_fixture_path(
             fixtures_dir,
             fixture_path,
             expected_sha
           ),
         :ok <-
           Store.verify_against_target_params(
             spec,
             expected_bytes,
             target_params
           ),
         {:ok, content} <-
           Store.read_regular_fixture_file(canonical_fixture_path),
         {:ok, validated} <- validate_payload(content, spec),
         true <-
           validated.content_sha256 == expected_sha and validated.byte_size == expected_bytes do
      fetched_at =
        case Map.get(decoded, "fetched_at") do
          iso when is_binary(iso) ->
            case DateTime.from_iso8601(iso) do
              {:ok, dt, _} -> dt
              _ -> DateTime.utc_now()
            end

          _ ->
            DateTime.utc_now()
        end

      {:ok,
       %FetchResult{
         connector: spec.connector,
         external_action_id: external_action_id,
         resource_canonical: Source.canonical_resource(spec),
         fixture_path: canonical_fixture_path,
         receipt_path: receipt_path,
         content_sha256: validated.content_sha256,
         byte_size: validated.byte_size,
         format: validated.format,
         fetched_at: fetched_at,
         reconciled_from_receipt: true
       }}
    else
      {:error, :receipt_not_found} -> {:error, :receipt_not_found}
      {:error, reason} -> {:error, {:receipt_integrity_failed, reason}}
      false -> {:error, {:receipt_integrity_failed, :digest_or_size_mismatch}}
      _ -> {:error, {:receipt_integrity_failed, :malformed_receipt}}
    end
  end

  # ---------------------------------------------------------------------------
  # Internal Helpers
  # ---------------------------------------------------------------------------

  defp resolve_raw_payload(_key, {:oversized, bytes}, _secret)
       when is_integer(bytes) and bytes > 0 do
    {:ok, String.duplicate("x", bytes)}
  end

  defp resolve_raw_payload(_key, {:invalid_format, raw}, _secret) when is_binary(raw) do
    {:ok, raw}
  end

  defp resolve_raw_payload(_key, :not_found, _secret) do
    {:error, :not_found}
  end

  defp resolve_raw_payload(_key, :timeout, _secret) do
    {:error, :connector_timeout}
  end

  defp resolve_raw_payload(_key, :auth_error, secret) do
    raw_upstream_error =
      "Azure DevOps HTTP 401 Unauthorized for Authorization: Basic #{secret}"

    Logger.warning("FakeAzureDevOps upstream auth failure: #{raw_upstream_error}")
    {:error, {:upstream_auth_failed, Redactor.redact(raw_upstream_error)}}
  end

  defp resolve_raw_payload(key, _fault, _secret) do
    case :ets.lookup(@table, {:fixture, key}) do
      [{{:fixture, ^key}, content}] -> {:ok, content}
      [] -> {:error, :not_found}
    end
  end

  defp maybe_trigger_post_fetch_crash(
         :crash_after_fetch_before_db_commit,
         %FetchResult{} = result
       ) do
    exit({:crash_after_fetch_before_db_commit, result.external_action_id, result.receipt_path})
  end

  defp maybe_trigger_post_fetch_crash(
         {:crash_after_fetch_before_db_commit, :exit},
         %FetchResult{} = result
       ) do
    exit({:crash_after_fetch_before_db_commit, result.external_action_id, result.receipt_path})
  end

  defp maybe_trigger_post_fetch_crash(
         {:crash_after_fetch_before_db_commit, :raise},
         %FetchResult{} = result
       ) do
    raise RuntimeError,
      message:
        "simulated crash after durable fetch receipt #{result.external_action_id} before DB commit"
  end

  defp maybe_trigger_post_fetch_crash(_fault, _result), do: :ok

  defp persist_fixture_and_receipt(spec, action_id, fixtures_dir, raw_payload, validated) do
    receipts_dir = Path.join(fixtures_dir, "receipts")
    fixture_path = Path.join(fixtures_dir, validated.content_sha256)

    receipt_path =
      Store.receipt_file_path(fixtures_dir, action_id)

    fetched_at = DateTime.utc_now()
    canonical = Source.canonical_resource(spec)

    with :ok <- File.mkdir_p(fixtures_dir),
         :ok <- File.mkdir_p(receipts_dir),
         :ok <- atomic_write_readonly_fixture(fixture_path, raw_payload),
         receipt_payload =
           Jason.encode!(%{
             "version" => 1,
             "external_action_id" => action_id,
             "connector" => spec.connector,
             "resource_canonical" => canonical,
             "expected_format" => Atom.to_string(validated.format),
             "max_bytes" => spec.max_bytes,
             "fixture_path" => fixture_path,
             "content_sha256" => validated.content_sha256,
             "byte_size" => validated.byte_size,
             "fetched_at" => DateTime.to_iso8601(fetched_at)
           }),
         :ok <- atomic_write_file(receipt_path, receipt_payload, 0o600) do
      {:ok,
       %FetchResult{
         connector: spec.connector,
         external_action_id: action_id,
         resource_canonical: canonical,
         fixture_path: fixture_path,
         receipt_path: receipt_path,
         content_sha256: validated.content_sha256,
         byte_size: validated.byte_size,
         format: validated.format,
         fetched_at: fetched_at,
         reconciled_from_receipt: false
       }}
    end
  end

  defp atomic_write_readonly_fixture(target_path, content) do
    if File.exists?(target_path) do
      # Content-addressed by SHA-256: verify existing file matches and ensure 0444.
      case File.read(target_path) do
        {:ok, existing} when existing == content ->
          File.chmod(target_path, 0o444)

        _ ->
          _ = File.chmod(target_path, 0o600)
          atomic_write_file(target_path, content, 0o444)
      end
    else
      atomic_write_file(target_path, content, 0o444)
    end
  end

  defp atomic_write_file(target_path, content, mode) do
    dir = Path.dirname(target_path)
    tmp_path = Path.join(dir, ".tmp_#{System.unique_integer([:positive, :monotonic])}")

    try do
      with {:ok, fd} <- File.open(tmp_path, [:write, :binary, :raw]),
           :ok <- :file.write(fd, content),
           :ok <- :file.sync(fd),
           :ok <- File.close(fd),
           :ok <- File.chmod(tmp_path, mode),
           :ok <- File.rename(tmp_path, target_path) do
        :ok
      else
        {:error, reason} ->
          File.rm(tmp_path)
          {:error, reason}
      end
    rescue
      error ->
        File.rm(tmp_path)
        {:error, Exception.message(error)}
    end
  end

  def build_ado_url(%FetchSpec{} = spec) do
    encoded_path = URI.encode_www_form(spec.path)

    "https://dev.azure.com/#{spec.organization}/#{spec.project}/_apis/git/repositories/" <>
      "#{spec.repository}/items?path=#{encoded_path}" <>
      "&versionDescriptor.versionType=commit&versionDescriptor.version=#{spec.commit_sha}" <>
      "&includeContent=true&api-version=#{@api_version}"
  end
end
