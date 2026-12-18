defmodule Beam.Connectors.Source do
  @moduledoc """
  Trusted read-only external data source connector behaviour and structs.

  Connectors execute strictly inside the trusted Elixir coordinator outside both
  ACP sessions and test sandboxes. Credentials live exclusively inside connector
  configuration/state, are registered with `Beam.Redactor`, and never enter
  prompts, sandboxes, worktrees, descriptions, errors, or logs.
  """

  defmodule FetchSpec do
    @moduledoc """
    Canonical specification for a single pinned read-only connector fetch.
    """

    @type format :: :json | :text

    @type t :: %__MODULE__{
            connector: String.t(),
            organization: String.t() | nil,
            project: String.t() | nil,
            repository: String.t() | nil,
            commit_sha: String.t() | nil,
            path: String.t() | nil,
            expected_format: format(),
            max_bytes: pos_integer(),
            external_action_id: String.t() | nil,
            fixtures_dir: String.t() | nil,
            run_id: String.t() | nil,
            task_id: String.t() | nil,
            check_name: String.t() | nil
          }

    defstruct connector: "azure_devops",
              organization: nil,
              project: nil,
              repository: nil,
              commit_sha: nil,
              path: nil,
              expected_format: :json,
              max_bytes: 1_048_576,
              external_action_id: nil,
              fixtures_dir: nil,
              run_id: nil,
              task_id: nil,
              check_name: nil
  end

  defmodule FetchDescription do
    @moduledoc """
    Server-authored description of an exact connector read operation for display
    on the Test Permissions approval screen.
    """

    @type t :: %__MODULE__{
            connector: String.t(),
            action_type: String.t(),
            resource_canonical: map(),
            exact_operation: String.t(),
            what_leaves_machine: String.t(),
            what_test_receives: String.t(),
            short_commit_sha: String.t(),
            full_commit_sha: String.t(),
            request_url: String.t() | nil
          }

    defstruct [
      :connector,
      :action_type,
      :resource_canonical,
      :exact_operation,
      :what_leaves_machine,
      :what_test_receives,
      :short_commit_sha,
      :full_commit_sha,
      :request_url
    ]
  end

  defmodule FetchResult do
    @moduledoc """
    Verified result of a single pinned connector fetch, referencing an immutable
    content-addressed read-only fixture file and its durable receipt.
    """

    @type t :: %__MODULE__{
            connector: String.t(),
            external_action_id: String.t() | nil,
            resource_canonical: map(),
            fixture_path: String.t(),
            receipt_path: String.t(),
            content_sha256: String.t(),
            byte_size: non_neg_integer(),
            format: FetchSpec.format(),
            fetched_at: DateTime.t(),
            reconciled_from_receipt: boolean()
          }

    defstruct [
      :connector,
      :external_action_id,
      :resource_canonical,
      :fixture_path,
      :receipt_path,
      :content_sha256,
      :byte_size,
      :format,
      :fetched_at,
      reconciled_from_receipt: false
    ]
  end

  @sha_regex ~r/\A([0-9a-fA-F]{40}|[0-9a-fA-F]{64})\z/
  @segment_regex ~r/\A[A-Za-z0-9._-]+\z/
  @default_max_bytes 1_048_576
  @hard_max_bytes 10 * 1024 * 1024

  @doc """
  Returns the hard upper byte ceiling (`10 MiB`) enforced across all connector
  fetches and receipts.
  """
  @spec hard_max_bytes() :: pos_integer()
  def hard_max_bytes, do: @hard_max_bytes

  @callback describe_request(FetchSpec.t() | map()) ::
              {:ok, FetchDescription.t()} | {:error, term()}

  @callback fetch_pinned(FetchSpec.t() | map(), opts :: keyword()) ::
              {:ok, FetchResult.t()} | {:error, term()}

  @callback validate_payload(binary(), FetchSpec.t() | map()) ::
              {:ok,
               %{
                 format: FetchSpec.format(),
                 byte_size: non_neg_integer(),
                 content_sha256: String.t()
               }}
              | {:error, term()}

  @callback reconcile_receipt(external_action_id :: String.t(), opts :: keyword()) ::
              {:ok, FetchResult.t()} | {:error, term()}

  @optional_callbacks reconcile_receipt: 2

  @doc """
  Resolves the configured connector adapter module.
  """
  @spec adapter(keyword()) :: module()
  def adapter(opts \\ []) do
    Keyword.get(opts, :connector_adapter) ||
      Keyword.get(opts, :adapter) ||
      Application.get_env(:beam, __MODULE__, [])[:adapter] ||
      Application.get_env(:beam, :connector_source, Beam.UnconfiguredProvider)
  end

  @doc """
  Generates server-authored descriptions for a validated fetch spec via the
  configured connector adapter.
  """
  @spec describe_request(FetchSpec.t() | map(), keyword()) ::
          {:ok, FetchDescription.t()} | {:error, term()}
  def describe_request(spec, opts \\ []) do
    adapter(opts).describe_request(spec)
  end

  @doc """
  Executes a single pinned read-only fetch via the configured connector adapter.
  """
  @spec fetch_pinned(FetchSpec.t() | map(), keyword()) ::
          {:ok, FetchResult.t()} | {:error, term()}
  def fetch_pinned(spec, opts \\ []) do
    adapter(opts).fetch_pinned(spec, opts)
  end

  @doc """
  Validates a fetched payload's byte size, UTF-8 validity, and expected format
  via the configured connector adapter.
  """
  @spec validate_payload(binary(), FetchSpec.t() | map(), keyword()) ::
          {:ok,
           %{
             format: FetchSpec.format(),
             byte_size: non_neg_integer(),
             content_sha256: String.t()
           }}
          | {:error, term()}
  def validate_payload(payload, spec, opts \\ []) do
    adapter(opts).validate_payload(payload, spec)
  end

  @doc """
  Reconciles a previously written durable fetch receipt without issuing a second
  external connector request.
  """
  @spec reconcile_receipt(String.t(), keyword()) :: {:ok, FetchResult.t()} | {:error, term()}
  def reconcile_receipt(external_action_id, opts \\ []) do
    mod = adapter(opts)

    if Code.ensure_loaded?(mod) and function_exported?(mod, :reconcile_receipt, 2) do
      mod.reconcile_receipt(external_action_id, opts)
    else
      {:error, :reconcile_not_supported}
    end
  end

  @doc """
  Normalizes and validates a `FetchSpec` struct or map, enforcing safe
  organization/project/repository segments, an immutable 40- or 64-character
  commit SHA, and a traversal-free POSIX file path.
  """
  @spec normalize_spec(FetchSpec.t() | map()) :: {:ok, FetchSpec.t()} | {:error, term()}
  def normalize_spec(%FetchSpec{} = spec) do
    normalize_spec(Map.from_struct(spec))
  end

  def normalize_spec(spec) when is_map(spec) do
    connector = fetch_string(spec, :connector) || "azure_devops"
    organization = fetch_string(spec, :organization)
    project = fetch_string(spec, :project)
    repository = fetch_string(spec, :repository)
    commit_sha = fetch_string(spec, :commit_sha) || fetch_string(spec, :revision)
    raw_path = fetch_string(spec, :path)

    with {:ok, max_bytes} <- resolve_max_bytes(spec),
         :ok <- validate_segment(:organization, organization),
         :ok <- validate_segment(:project, project),
         :ok <- validate_segment(:repository, repository),
         {:ok, normalized_sha} <- validate_commit_sha(commit_sha),
         {:ok, normalized_path} <- validate_path(raw_path),
         {:ok, expected_format} <- resolve_format(spec, normalized_path) do
      {:ok,
       %FetchSpec{
         connector: connector,
         organization: organization,
         project: project,
         repository: repository,
         commit_sha: normalized_sha,
         path: normalized_path,
         expected_format: expected_format,
         max_bytes: max_bytes,
         external_action_id: fetch_string(spec, :external_action_id),
         fixtures_dir: fetch_string(spec, :fixtures_dir),
         run_id: fetch_string(spec, :run_id),
         task_id: fetch_string(spec, :task_id),
         check_name: fetch_string(spec, :check_name)
       }}
    end
  end

  def normalize_spec(_), do: {:error, :invalid_fetch_spec}

  @doc """
  Returns the canonical resource map for a validated `FetchSpec`.
  """
  @spec canonical_resource(FetchSpec.t()) :: map()
  def canonical_resource(%FetchSpec{} = spec) do
    %{
      "connector" => spec.connector,
      "organization" => spec.organization,
      "project" => spec.project,
      "repository" => spec.repository,
      "commit_sha" => spec.commit_sha,
      "path" => spec.path
    }
  end

  @doc """
  Validates a full immutable 40-character SHA-1 or 64-character SHA-256 hex
  commit identifier. Mutable branch names, tags, and short SHAs are rejected.
  """
  @spec validate_commit_sha(term()) :: {:ok, String.t()} | {:error, :invalid_commit_sha}
  def validate_commit_sha(sha) when is_binary(sha) do
    trimmed = String.trim(sha)

    if Regex.match?(@sha_regex, trimmed) do
      {:ok, String.downcase(trimmed)}
    else
      {:error, :invalid_commit_sha}
    end
  end

  def validate_commit_sha(_), do: {:error, :invalid_commit_sha}

  @doc """
  Validates and normalizes a repository file path, rejecting empty paths, NUL
  bytes, backslashes, path traversal (`..`), and glob wildcards.
  """
  @spec validate_path(term()) :: {:ok, String.t()} | {:error, :invalid_resource_path}
  def validate_path(path) when is_binary(path) do
    trimmed = String.trim(path)

    cond do
      trimmed == "" ->
        {:error, :invalid_resource_path}

      String.contains?(trimmed, ["\0", "\\", "*", "?", "[", "]"]) ->
        {:error, :invalid_resource_path}

      true ->
        segments =
          trimmed
          |> String.trim_leading("/")
          |> String.split("/", trim: false)

        if segments == [""] or
             Enum.any?(segments, fn seg -> seg in ["", ".", ".."] end) do
          {:error, :invalid_resource_path}
        else
          {:ok, "/" <> Enum.join(segments, "/")}
        end
    end
  end

  def validate_path(_), do: {:error, :invalid_resource_path}

  @doc """
  Returns the default fixtures storage directory under the configured `:data_dir`.
  """
  @spec default_fixtures_dir() :: String.t()
  def default_fixtures_dir do
    data_dir =
      Application.get_env(:beam, :data_dir) ||
        Path.join(System.tmp_dir!(), "beam_data")

    Path.join(data_dir, "fixtures")
  end

  defp validate_segment(field, value) when is_binary(value) do
    if value != "" and value not in [".", ".."] and Regex.match?(@segment_regex, value) do
      :ok
    else
      {:error, {:invalid_field, field}}
    end
  end

  defp validate_segment(field, _), do: {:error, {:missing_field, field}}

  defp resolve_format(spec, normalized_path) do
    raw =
      case Map.fetch(spec, :expected_format) do
        {:ok, v} when not is_nil(v) -> v
        _ -> Map.get(spec, "expected_format")
      end

    case raw do
      nil ->
        if String.ends_with?(String.downcase(normalized_path), ".json") do
          {:ok, :json}
        else
          {:ok, :text}
        end

      :json ->
        {:ok, :json}

      "json" ->
        {:ok, :json}

      :text ->
        {:ok, :text}

      "text" ->
        {:ok, :text}

      other ->
        {:error, {:unsupported_format, other}}
    end
  end

  defp fetch_string(map, key) do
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

  defp resolve_max_bytes(map) do
    val =
      case Map.fetch(map, :max_bytes) do
        {:ok, v} when not is_nil(v) -> v
        _ -> Map.get(map, "max_bytes")
      end

    cond do
      is_nil(val) ->
        {:ok, @default_max_bytes}

      is_integer(val) and val > 0 and val <= @hard_max_bytes ->
        {:ok, val}

      is_integer(val) and val > @hard_max_bytes ->
        {:error, {:max_bytes_exceeded, %{requested: val, max_allowed: @hard_max_bytes}}}

      true ->
        {:error, :invalid_max_bytes}
    end
  end
end
