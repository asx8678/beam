defmodule Beam.Connectors.FakeAzureDevOps do
  @moduledoc """
  Deterministic ETS/GenServer mock implementing `Beam.Connectors.Source`,
  modeling the Azure DevOps Git Items REST 7.1 pinned-commit endpoint:

      GET https://dev.azure.com/{organization}/{project}/_apis/git/repositories/{repository}/items
          ?path={path}&versionDescriptor.versionType=commit&versionDescriptor.version={commitSha}
          &includeContent=true&api-version=7.1

  Security & reliability properties:
  - Holds a mock Personal Access Token internally, registers it with
    `Beam.Redactor`, and NEVER emits it into descriptions, results,
    receipts, errors, or logs.
  - Tracks exact `fetch_count` (`0` before approval; `describe_request/1` never
    performs an external read).
  - Validates max payload byte size and UTF-8/JSON/text format before persisting.
  - Computes SHA-256 content digests and atomically writes both a read-only
    (`0444`) content-addressed fixture file and a durable JSON receipt file.
  - Supports `:crash_after_fetch_before_db_commit` fault injection and
    `reconcile_receipt/2` for Milestone 6 restart reconciliation with zero
    duplicate external fetches.
  """

  use GenServer

  require Logger

  alias Beam.Connectors.Source
  alias Beam.Connectors.Source.{FetchDescription, FetchResult, FetchSpec}
  alias Beam.Redactor

  @behaviour Beam.Connectors.Source

  @table :beam_fake_ado_state
  @default_secret "ado_mock_pat_9f8e7d6c5b4a3210_internal_only"
  @api_version "7.1"

  # ---------------------------------------------------------------------------
  # Supervision & Test Control API
  # ---------------------------------------------------------------------------

  @doc """
  Starts the optional `FakeAzureDevOps` GenServer (state lives in a named public
  ETS table initialized lazily so both supervised and direct unit-test calls
  work seamlessly).
  """
  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @impl GenServer
  def init(opts) do
    ensure_initialized()

    if secret = Keyword.get(opts, :secret) do
      set_secret(secret)
    end

    {:ok, %{}}
  end

  @doc """
  Clears all seeded fixtures, fetch counters, call logs, and fault injections,
  and re-registers the internal mock credential with `Beam.Redactor`.
  """
  @spec reset() :: :ok
  def reset do
    ensure_table()
    :ets.delete_all_objects(@table)
    :ets.insert(@table, {:secret, @default_secret})
    :ets.insert(@table, {:total_fetches, 0})
    :ets.insert(@table, {:calls, []})
    :ets.insert(@table, {:fault, nil})
    Redactor.register_secret(@default_secret)
    :ok
  end

  @doc """
  Sets the internal mock Azure DevOps PAT used by this connector and registers
  it immediately with `Beam.Redactor` so it can never leak.
  """
  @spec set_secret(String.t()) :: :ok
  def set_secret(secret) when is_binary(secret) and byte_size(secret) >= 6 do
    ensure_initialized()
    :ets.insert(@table, {:secret, secret})
    Redactor.register_secret(secret)
    :ok
  end

  @doc """
  Seeds a pinned fixture file at `{org, project, repo, full_commit_sha, path}`.
  """
  @spec put_fixture(String.t(), String.t(), String.t(), String.t(), String.t(), binary()) ::
          :ok | {:error, term()}
  def put_fixture(org, project, repo, commit_sha, path, content) when is_binary(content) do
    ensure_initialized()

    with {:ok, spec} <-
           Source.normalize_spec(%{
             connector: "azure_devops",
             organization: org,
             project: project,
             repository: repo,
             commit_sha: commit_sha,
             path: path
           }) do
      key = fixture_key(spec)
      :ets.insert(@table, {{:fixture, key}, content})
      :ok
    end
  end

  @doc """
  Seeds a pinned fixture file using a `FetchSpec` or map.
  """
  @spec put_fixture(FetchSpec.t() | map(), binary()) :: :ok | {:error, term()}
  def put_fixture(spec_or_map, content) when is_binary(content) do
    ensure_initialized()

    with {:ok, spec} <- Source.normalize_spec(spec_or_map) do
      :ets.insert(@table, {{:fixture, fixture_key(spec)}, content})
      :ok
    end
  end

  @doc """
  Configures a fault injection for the next `fetch_pinned/2` invocation.

  Supported faults:
  - `:crash_after_fetch_before_db_commit` (writes read-only fixture + durable
    receipt, increments `fetch_count`, then exits to simulate mid-commit crash)
  - `{:crash_after_fetch_before_db_commit, :raise}` (same, raising an exception)
  - `{:oversized, byte_count}`
  - `{:invalid_format, raw_binary}`
  - `:not_found`
  - `:timeout`
  - `:auth_error` (simulates an upstream 401 containing the internal secret to
    verify redaction)
  """
  @spec inject_fault(term()) :: :ok
  def inject_fault(fault) do
    ensure_initialized()
    :ets.insert(@table, {:fault, fault})
    :ok
  end

  @doc """
  Clears any active fault injection.
  """
  @spec clear_faults() :: :ok
  def clear_faults do
    ensure_initialized()
    :ets.insert(@table, {:fault, nil})
    :ok
  end

  @doc """
  Returns the total number of external fetch attempts performed by this mock.
  """
  @spec fetch_count() :: non_neg_integer()
  def fetch_count do
    ensure_initialized()

    case :ets.lookup(@table, :total_fetches) do
      [{:total_fetches, count}] -> count
      _ -> 0
    end
  end

  @doc """
  Returns the number of external fetches performed for a specific pinned
  resource tuple `{org, project, repo, commit_sha, path}` or `FetchSpec`/map.
  """
  @spec fetch_count(tuple() | FetchSpec.t() | map()) :: non_neg_integer()
  def fetch_count({org, project, repo, commit_sha, path}) do
    ensure_initialized()

    case Source.normalize_spec(%{
           organization: org,
           project: project,
           repository: repo,
           commit_sha: commit_sha,
           path: path
         }) do
      {:ok, spec} -> lookup_key_count(fixture_key(spec))
      _ -> 0
    end
  end

  def fetch_count(spec_or_map) when is_map(spec_or_map) do
    ensure_initialized()

    case Source.normalize_spec(spec_or_map) do
      {:ok, spec} -> lookup_key_count(fixture_key(spec))
      _ -> 0
    end
  end

  @doc """
  Returns the list of recorded secret-free fetch calls (oldest first).
  """
  @spec calls() :: [map()]
  def calls do
    ensure_initialized()

    case :ets.lookup(@table, :calls) do
      [{:calls, entries}] -> Enum.reverse(entries)
      _ -> []
    end
  end

  # ---------------------------------------------------------------------------
  # Beam.Connectors.Source Behaviour Implementation
  # ---------------------------------------------------------------------------

  @impl Source
  def describe_request(spec_or_map) do
    ensure_initialized()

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

  @impl Source
  def validate_payload(payload, spec_or_map) when is_binary(payload) do
    with {:ok, spec} <- Source.normalize_spec(spec_or_map) do
      byte_size = byte_size(payload)

      cond do
        byte_size > spec.max_bytes ->
          {:error,
           {:payload_too_large, %{actual_bytes: byte_size, max_bytes: spec.max_bytes}}}

        not String.valid?(payload) ->
          {:error, :invalid_utf8_payload}

        spec.expected_format == :json ->
          case Jason.decode(payload) do
            {:ok, _decoded} ->
              {:ok,
               %{
                 format: :json,
                 byte_size: byte_size,
                 content_sha256: sha256_hex(payload)
               }}

            {:error, decode_error} ->
              {:error,
               {:invalid_json_payload,
                decode_error |> Exception.message() |> Redactor.redact()}}
          end

        true ->
          {:ok,
           %{
             format: :text,
             byte_size: byte_size,
             content_sha256: sha256_hex(payload)
           }}
      end
    end
  end

  def validate_payload(_payload, _spec), do: {:error, :invalid_payload_type}

  @impl Source
  def fetch_pinned(spec_or_map, opts \\ []) do
    ensure_initialized()

    with {:ok, spec} <- Source.normalize_spec(spec_or_map) do
      key = fixture_key(spec)
      fixtures_dir = Keyword.get(opts, :fixtures_dir) || spec.fixtures_dir || Source.default_fixtures_dir()
      action_id = Keyword.get(opts, :external_action_id) || spec.external_action_id || generate_action_id()

      # Record the external read attempt (secret-free) before inspecting payload
      record_fetch_call(spec, key, action_id)

      # Ensure internal secret is registered with Redactor prior to any logging/error handling
      secret = current_secret()
      Redactor.register_secret(secret)

      fault = consume_or_peek_fault(opts)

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

  @impl Source
  def reconcile_receipt(external_action_id, opts \\ []) when is_binary(external_action_id) do
    ensure_initialized()

    fixtures_dir = Keyword.get(opts, :fixtures_dir) || Source.default_fixtures_dir()
    receipt_path = receipt_file_path(fixtures_dir, external_action_id)

    with {:ok, raw_receipt} <- read_receipt_file(receipt_path),
         {:ok, decoded} <- Jason.decode(raw_receipt),
         {:ok, spec} <- spec_from_receipt(decoded),
         fixture_path when is_binary(fixture_path) <- Map.get(decoded, "fixture_path"),
         expected_sha when is_binary(expected_sha) <- Map.get(decoded, "content_sha256"),
         expected_bytes when is_integer(expected_bytes) <- Map.get(decoded, "byte_size"),
         {:ok, content} <- read_fixture_file(fixture_path),
         {:ok, validated} <- validate_payload(content, spec),
         true <- validated.content_sha256 == expected_sha and validated.byte_size == expected_bytes do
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
         fixture_path: fixture_path,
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

  defp maybe_trigger_post_fetch_crash(:crash_after_fetch_before_db_commit, %FetchResult{} = result) do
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
    receipt_path = receipt_file_path(fixtures_dir, action_id)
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

  defp build_ado_url(%FetchSpec{} = spec) do
    encoded_path = URI.encode_www_form(spec.path)

    "https://dev.azure.com/#{spec.organization}/#{spec.project}/_apis/git/repositories/" <>
      "#{spec.repository}/items?path=#{encoded_path}" <>
      "&versionDescriptor.versionType=commit&versionDescriptor.version=#{spec.commit_sha}" <>
      "&includeContent=true&api-version=#{@api_version}"
  end

  defp record_fetch_call(%FetchSpec{} = spec, key, action_id) do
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
      request_url: build_ado_url(spec),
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

  defp consume_or_peek_fault(opts) do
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

  defp read_receipt_file(path) do
    case File.read(path) do
      {:ok, raw} -> {:ok, raw}
      {:error, :enoent} -> {:error, :receipt_not_found}
      {:error, reason} -> {:error, reason}
    end
  end

  defp read_fixture_file(path) do
    case File.read(path) do
      {:ok, raw} -> {:ok, raw}
      {:error, reason} -> {:error, {:fixture_unreadable, reason}}
    end
  end

  defp spec_from_receipt(%{"resource_canonical" => res} = decoded) when is_map(res) do
    res
    |> Map.put("expected_format", Map.get(decoded, "expected_format"))
    |> Map.put("max_bytes", Map.get(decoded, "max_bytes"))
    |> Map.put("external_action_id", Map.get(decoded, "external_action_id"))
    |> Source.normalize_spec()
  end

  defp spec_from_receipt(_), do: {:error, :missing_resource_canonical}

  defp receipt_file_path(fixtures_dir, external_action_id) do
    safe_id = String.replace(external_action_id, ~r/[^A-Za-z0-9._-]/, "_")
    Path.join([fixtures_dir, "receipts", "#{safe_id}.json"])
  end

  defp fixture_key(%FetchSpec{} = spec) do
    {spec.organization, spec.project, spec.repository, spec.commit_sha, spec.path}
  end

  defp lookup_key_count(key) do
    case :ets.lookup(@table, {:key_fetches, key}) do
      [{{:key_fetches, ^key}, count}] -> count
      _ -> 0
    end
  end

  defp current_secret do
    case :ets.lookup(@table, :secret) do
      [{:secret, secret}] when is_binary(secret) -> secret
      _ -> @default_secret
    end
  end

  defp sha256_hex(binary) do
    :crypto.hash(:sha256, binary) |> Base.encode16(case: :lower)
  end

  defp generate_action_id do
    "ado_fetch_#{System.unique_integer([:positive, :monotonic])}_#{:crypto.strong_rand_bytes(6) |> Base.encode16(case: :lower)}"
  end

  defp ensure_initialized do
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

  defp ensure_table do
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
