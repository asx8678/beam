defmodule Beam.ConnectorsFakeAdoTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Beam.Connectors.{FakeAzureDevOps, Source}
  alias Beam.Connectors.Source.{FetchDescription, FetchResult, FetchSpec}
  alias Beam.Redactor

  @pinned_sha "7b4f0c20123456789abcdef0123456789abcdef0"
  @sample_json ~s({"order_id": "ORD-248", "subtotal_cents": 1000, "discount_pct": 10})

  setup do
    FakeAzureDevOps.reset()

    fixtures_dir =
      Path.join(
        System.tmp_dir!(),
        "beam_ado_fixtures_#{System.unique_integer([:positive, :monotonic])}"
      )

    on_exit(fn ->
      FakeAzureDevOps.reset()
      File.rm_rf(fixtures_dir)
    end)

    spec = %FetchSpec{
      connector: "azure_devops",
      organization: "Demo",
      project: "Shop",
      repository: "fixtures",
      commit_sha: @pinned_sha,
      path: "/checkout/order.json",
      expected_format: :json,
      max_bytes: 1_048_576,
      fixtures_dir: fixtures_dir
    }

    {:ok, spec: spec, fixtures_dir: fixtures_dir}
  end

  test "describe_request/1 generates exact server-authored Section 6 fields with 0 fetches", %{
    spec: spec
  } do
    assert FakeAzureDevOps.fetch_count() == 0

    assert {:ok, %FetchDescription{} = desc} = Source.describe_request(spec)

    assert desc.connector == "azure_devops"
    assert desc.action_type == "read_file"
    assert desc.short_commit_sha == "7b4f0c2"
    assert desc.full_commit_sha == @pinned_sha

    assert desc.exact_operation ==
             "The Elixir connector reads `/checkout/order.json` from organization `Demo`, " <>
               "project `Shop`, repository `fixtures`, commit `7b4f0c2` (#{@pinned_sha})."

    assert desc.what_leaves_machine ==
             "The connector sends the organization, project, repository, revision and file path " <>
               "to Azure DevOps and authenticates separately. No test logs or source code are uploaded."

    assert desc.what_test_receives ==
             "One read-only fixture. No token, repository access or external connection."

    assert desc.request_url =~
             "https://dev.azure.com/Demo/Shop/_apis/git/repositories/fixtures/items"

    assert desc.request_url =~ "versionDescriptor.versionType=commit"
    assert desc.request_url =~ "versionDescriptor.version=#{@pinned_sha}"
    assert desc.request_url =~ "api-version=7.1"

    # Zero external reads occur before approval
    assert FakeAzureDevOps.fetch_count() == 0
    assert FakeAzureDevOps.fetch_count(spec) == 0
  end

  test "rejects mutable refs, short SHAs, path traversal, and glob wildcards", %{spec: spec} do
    assert {:error, :invalid_commit_sha} =
             Source.describe_request(%{spec | commit_sha: "main"})

    assert {:error, :invalid_commit_sha} =
             Source.describe_request(%{spec | commit_sha: "v1.2.3"})

    assert {:error, :invalid_commit_sha} =
             Source.describe_request(%{spec | commit_sha: "7b4f0c2"})

    assert {:error, :invalid_resource_path} =
             Source.describe_request(%{spec | path: "/checkout/../secrets.json"})

    assert {:error, :invalid_resource_path} =
             Source.describe_request(%{spec | path: "/checkout/*.json"})

    assert FakeAzureDevOps.fetch_count() == 0
  end

  test "fetch_pinned/2 tracks exact fetch_count, validates SHA-256, and writes 0444 read-only fixture + durable receipt",
       %{spec: spec} do
    assert :ok =
             FakeAzureDevOps.put_fixture(
               "Demo",
               "Shop",
               "fixtures",
               @pinned_sha,
               "/checkout/order.json",
               @sample_json
             )

    assert FakeAzureDevOps.fetch_count() == 0

    assert {:ok, %FetchResult{} = result} =
             Source.fetch_pinned(spec, external_action_id: "ext-action-1")

    assert FakeAzureDevOps.fetch_count() == 1

    assert FakeAzureDevOps.fetch_count(
             {"Demo", "Shop", "fixtures", @pinned_sha, "/checkout/order.json"}
           ) == 1

    assert FakeAzureDevOps.fetch_count(spec) == 1

    expected_sha256 = :crypto.hash(:sha256, @sample_json) |> Base.encode16(case: :lower)
    assert result.content_sha256 == expected_sha256
    assert result.byte_size == byte_size(@sample_json)
    assert result.format == :json
    assert result.reconciled_from_receipt == false

    # Fixture file exists, matches exact bytes, and has read-only 0444 permissions
    assert File.exists?(result.fixture_path)
    assert File.read!(result.fixture_path) == @sample_json
    fixture_stat = File.stat!(result.fixture_path)
    assert Bitwise.band(fixture_stat.mode, 0o777) == 0o444

    # Durable receipt exists and contains matching metadata
    assert File.exists?(result.receipt_path)
    receipt = File.read!(result.receipt_path) |> Jason.decode!()
    assert receipt["external_action_id"] == "ext-action-1"
    assert receipt["content_sha256"] == expected_sha256
    assert receipt["byte_size"] == byte_size(@sample_json)
    assert receipt["resource_canonical"]["commit_sha"] == @pinned_sha
    assert receipt["resource_canonical"]["path"] == "/checkout/order.json"
  end

  test "rejects oversized payloads, malformed JSON, and invalid UTF-8 while accepting valid text fixtures",
       %{spec: spec} do
    small_spec = %{spec | max_bytes: 32}

    assert {:error, {:payload_too_large, %{actual_bytes: 64, max_bytes: 32}}} =
             Source.validate_payload(String.duplicate("a", 64), small_spec)

    assert {:error, {:invalid_json_payload, _}} =
             Source.validate_payload("{not valid json", spec)

    assert {:error, :invalid_utf8_payload} =
             Source.validate_payload(<<0xFF, 0xFE, 0x00>>, spec)

    # Fault injections through fetch_pinned/2
    FakeAzureDevOps.inject_fault({:oversized, 128})
    assert {:error, {:payload_too_large, _}} = Source.fetch_pinned(small_spec)

    FakeAzureDevOps.inject_fault({:invalid_format, "{broken-json"})
    assert {:error, {:invalid_json_payload, _}} = Source.fetch_pinned(spec)

    # Valid plain text fixture
    text_spec = %{spec | path: "/checkout/notes.txt", expected_format: :text}
    assert :ok = FakeAzureDevOps.put_fixture(text_spec, "sanitized checkout note\n")
    assert {:ok, %FetchResult{format: :text}} = Source.fetch_pinned(text_spec)
  end

  test "never emits internal mock PAT in logs, descriptions, receipts, call history, errors, or results",
       %{spec: spec} do
    pat = "ado_super_secret_pat_value_never_leak_998877"
    Redactor.install_logger_filter()
    FakeAzureDevOps.set_secret(pat)

    assert :ok = FakeAzureDevOps.put_fixture(spec, @sample_json)

    log_output =
      capture_log([level: :debug], fn ->
        assert {:ok, desc} = Source.describe_request(spec)
        refute inspect(desc) =~ pat

        assert {:ok, result} = Source.fetch_pinned(spec, external_action_id: "ext-secret-check")
        refute inspect(result) =~ pat
        refute File.read!(result.receipt_path) =~ pat
        refute inspect(FakeAzureDevOps.calls()) =~ pat

        # Simulated upstream 401 referencing the PAT must also scrub completely
        FakeAzureDevOps.inject_fault(:auth_error)
        assert {:error, err} = Source.fetch_pinned(spec, external_action_id: "ext-auth-err")
        refute inspect(err) =~ pat
        assert inspect(err) =~ "[REDACTED]"
      end)

    refute log_output =~ pat
  end

  test "crash-after-fetch writes durable receipt enabling restart reconciliation with zero second fetch",
       %{spec: spec, fixtures_dir: fixtures_dir} do
    assert :ok = FakeAzureDevOps.put_fixture(spec, @sample_json)
    FakeAzureDevOps.inject_fault(:crash_after_fetch_before_db_commit)

    action_id = "ext-crash-reconcile-1"

    # Simulate caller process crashing after durable fixture + receipt write, before DB commit
    {pid, ref} =
      spawn_monitor(fn ->
        Source.fetch_pinned(spec, external_action_id: action_id)
      end)

    assert_receive {:DOWN, ^ref, :process, ^pid,
                    {:crash_after_fetch_before_db_commit, ^action_id, receipt_path}},
                   2_000

    assert File.exists?(receipt_path)
    assert FakeAzureDevOps.fetch_count() == 1

    # On restart, reconciler recovers exact result from durable receipt with ZERO additional fetch
    assert {:ok, %FetchResult{} = reconciled} =
             Source.reconcile_receipt(action_id, fixtures_dir: fixtures_dir)

    assert reconciled.reconciled_from_receipt == true
    assert reconciled.external_action_id == action_id

    assert reconciled.content_sha256 ==
             :crypto.hash(:sha256, @sample_json) |> Base.encode16(case: :lower)

    assert FakeAzureDevOps.fetch_count() == 1

    # Tampered fixture file fails integrity verification instead of silently trusting or re-fetching
    File.chmod!(reconciled.fixture_path, 0o600)
    File.write!(reconciled.fixture_path, ~s({"tampered": true}))

    assert {:error, {:receipt_integrity_failed, :digest_or_size_mismatch}} =
             Source.reconcile_receipt(action_id, fixtures_dir: fixtures_dir)

    assert FakeAzureDevOps.fetch_count() == 1
  end

  test "enforces hard 10 MiB max_bytes ceiling and rejects tampered receipt paths, symlinks, and target_params drift",
       %{spec: spec, fixtures_dir: fixtures_dir} do
    # 1. Hard upper max_bytes ceiling (10 MiB)
    over_limit = Source.hard_max_bytes() + 1

    assert {:error, {:max_bytes_exceeded, %{requested: ^over_limit}}} =
             Source.normalize_spec(%{spec | max_bytes: over_limit})

    assert {:error, {:max_bytes_exceeded, _}} =
             Source.validate_payload("{}", %{spec | max_bytes: over_limit})

    # 2. Create a valid receipt then tamper with it in multiple ways
    assert :ok = FakeAzureDevOps.put_fixture(spec, @sample_json)

    assert {:ok, %FetchResult{} = res} =
             Source.fetch_pinned(spec, external_action_id: "ext-tamper-1")

    # Matching target_params succeeds
    assert {:ok, %FetchResult{reconciled_from_receipt: true}} =
             Source.reconcile_receipt("ext-tamper-1",
               fixtures_dir: fixtures_dir,
               target_params: %{
                 "resource_canonical" => Source.canonical_resource(spec),
                 "max_bytes" => 1_048_576,
                 "expected_format" => "json"
               }
             )

    # Mismatched target_params (e.g. different path) fails closed
    assert {:error, {:receipt_integrity_failed, :target_params_resource_mismatch}} =
             Source.reconcile_receipt("ext-tamper-1",
               fixtures_dir: fixtures_dir,
               target_params: %{
                 "resource_canonical" =>
                   Map.put(Source.canonical_resource(spec), "path", "/other/file.json")
               }
             )

    original_receipt = File.read!(res.receipt_path) |> Jason.decode!()

    # 3. Tampered external fixture_path pointing outside fixtures_dir/<sha> MUST be rejected
    tampered_path_receipt = Map.put(original_receipt, "fixture_path", "/etc/hosts")
    File.write!(res.receipt_path, Jason.encode!(tampered_path_receipt))

    assert {:error, {:receipt_integrity_failed, :tampered_fixture_path}} =
             Source.reconcile_receipt("ext-tamper-1", fixtures_dir: fixtures_dir)

    # 4. Tampered max_bytes exceeding hard 10 MiB ceiling MUST be rejected
    tampered_max_receipt = Map.put(original_receipt, "max_bytes", over_limit)
    File.write!(res.receipt_path, Jason.encode!(tampered_max_receipt))

    assert {:error, {:receipt_integrity_failed, {:max_bytes_exceeded, _}}} =
             Source.reconcile_receipt("ext-tamper-1", fixtures_dir: fixtures_dir)

    # 5. Restore receipt, replace fixture file with a symlink -> MUST be rejected
    File.write!(res.receipt_path, Jason.encode!(original_receipt))
    File.chmod!(res.fixture_path, 0o600)
    File.rm!(res.fixture_path)
    File.ln_s!("/etc/hosts", res.fixture_path)

    assert {:error, {:receipt_integrity_failed, {:fixture_not_regular_file, :symlink}}} =
             Source.reconcile_receipt("ext-tamper-1", fixtures_dir: fixtures_dir)
  end
end
