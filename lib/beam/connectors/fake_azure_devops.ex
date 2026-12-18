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
  alias Beam.Connectors.Source
  alias Beam.Connectors.Source.FetchSpec

  @behaviour Beam.Connectors.Source

  @doc """
  Starts the optional `FakeAzureDevOps` GenServer (state lives in a named public
  ETS table initialized lazily so both supervised and direct unit-test calls
  work seamlessly).
  """
  defdelegate start_link(opts \\ []), to: Beam.Connectors.FakeAzureDevOps.Fixtures

  @impl GenServer
  defdelegate init(opts), to: Beam.Connectors.FakeAzureDevOps.Fixtures

  @doc """
  Clears all seeded fixtures, fetch counters, call logs, and fault injections,
  and re-registers the internal mock credential with `Beam.Redactor`.
  """
  @spec reset() :: :ok
  defdelegate reset(), to: Beam.Connectors.FakeAzureDevOps.Fixtures

  @doc """
  Sets the internal mock Azure DevOps PAT used by this connector and registers
  it immediately with `Beam.Redactor` so it can never leak.
  """
  @spec set_secret(String.t()) :: :ok
  defdelegate set_secret(secret), to: Beam.Connectors.FakeAzureDevOps.Fixtures

  @doc """
  Seeds a pinned fixture file at `{org, project, repo, full_commit_sha, path}`.
  """
  @spec put_fixture(String.t(), String.t(), String.t(), String.t(), String.t(), binary()) ::
          :ok | {:error, term()}
  defdelegate put_fixture(org, project, repo, commit_sha, path, content),
    to: Beam.Connectors.FakeAzureDevOps.Fixtures

  @doc """
  Seeds a pinned fixture file using a `FetchSpec` or map.
  """
  @spec put_fixture(FetchSpec.t() | map(), binary()) :: :ok | {:error, term()}
  defdelegate put_fixture(spec_or_map, content), to: Beam.Connectors.FakeAzureDevOps.Fixtures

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
  defdelegate inject_fault(fault), to: Beam.Connectors.FakeAzureDevOps.Fixtures

  @doc """
  Clears any active fault injection.
  """
  @spec clear_faults() :: :ok
  defdelegate clear_faults(), to: Beam.Connectors.FakeAzureDevOps.Fixtures

  @doc """
  Returns the total number of external fetch attempts performed by this mock.
  """
  @spec fetch_count() :: non_neg_integer()
  defdelegate fetch_count(), to: Beam.Connectors.FakeAzureDevOps.Fixtures

  @doc """
  Returns the number of external fetches performed for a specific pinned
  resource tuple `{org, project, repo, commit_sha, path}` or `FetchSpec`/map.
  """
  @spec fetch_count(tuple() | FetchSpec.t() | map()) :: non_neg_integer()
  defdelegate fetch_count(spec), to: Beam.Connectors.FakeAzureDevOps.Fixtures

  @doc """
  Returns the list of recorded secret-free fetch calls (oldest first).
  """
  @spec calls() :: [map()]
  defdelegate calls(), to: Beam.Connectors.FakeAzureDevOps.Fixtures

  @impl Source
  defdelegate describe_request(spec_or_map), to: Beam.Connectors.FakeAzureDevOps.Fixtures

  @impl Source
  defdelegate validate_payload(payload, spec_or_map), to: Beam.Connectors.FakeAzureDevOps.Fixtures

  @impl Source
  defdelegate fetch_pinned(spec_or_map, opts \\ []), to: Beam.Connectors.FakeAzureDevOps.Fixtures

  @impl Source
  defdelegate reconcile_receipt(external_action_id, opts \\ []),
    to: Beam.Connectors.FakeAzureDevOps.Fixtures
end
