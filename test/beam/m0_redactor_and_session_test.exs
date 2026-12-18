defmodule Beam.M0RedactorAndSessionTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog
  require Logger

  alias Beam.{Auth, Redactor}
  alias Beam.Auth.{LocalSession, Operator, UnauthorizedError}

  setup do
    original_state_dir = Application.get_env(:beam, :state_dir)

    tmp_state_dir =
      Path.join(
        System.tmp_dir!(),
        "beam_state_test_#{System.unique_integer([:positive, :monotonic])}"
      )

    Application.put_env(:beam, :state_dir, tmp_state_dir)
    {:ok, meta} = LocalSession.ensure_initialized(tmp_state_dir)

    on_exit(fn ->
      Application.put_env(:beam, :state_dir, original_state_dir)
      File.rm_rf(tmp_state_dir)
    end)

    %{state_dir: tmp_state_dir, meta: meta}
  end

  test "LocalSession initializes 0700 dir and 0600 secret_key_base + operator.token", %{
    state_dir: dir,
    meta: meta
  } do
    dir_stat = File.stat!(dir)
    skb_stat = File.stat!(meta.secret_key_base_path)
    tok_stat = File.stat!(meta.operator_token_path)

    assert Bitwise.band(dir_stat.mode, 0o777) == 0o700
    assert Bitwise.band(skb_stat.mode, 0o777) == 0o600
    assert Bitwise.band(tok_stat.mode, 0o777) == 0o600

    secret_key_base = File.read!(meta.secret_key_base_path) |> String.trim()
    operator_token = LocalSession.read_operator_token(dir)

    assert byte_size(secret_key_base) >= 64
    assert byte_size(operator_token) >= 32
    assert String.length(meta.token_digest) == 64

    assert {:ok, meta.token_digest} == LocalSession.verify_token(operator_token, dir)
    assert {:error, :invalid_token} == LocalSession.verify_token("wrong-token", dir)
    assert {:error, :invalid_token} == LocalSession.verify_token("", dir)
    assert {:error, :invalid_token} == LocalSession.verify_token(nil, dir)

    assert :ok == LocalSession.verify_token_digest(meta.token_digest, dir)

    assert {:error, :invalid_session} ==
             LocalSession.verify_token_digest(String.duplicate("0", 64), dir)
  end

  test "Auth.authenticate_token, verify_session_digest, and authorize! enforce live token rotation",
       %{
         state_dir: dir
       } do
    token = LocalSession.read_operator_token(dir)

    assert {:ok, %Operator{id: "local_owner", role: :local_owner} = operator} =
             Auth.authenticate_token(token)

    assert {:ok, ^operator} =
             Auth.verify_session_digest(%{
               "operator_id" => operator.id,
               "session_id" => operator.session_id,
               "token_digest" => operator.token_digest
             })

    assert :ok == Auth.authorize!(operator, :create_run, :project)

    # Rotate operator.token -> old token, old digest, and old Operator struct are rejected immediately
    {:ok, %{token_digest: new_digest}} = LocalSession.rotate_token(dir)
    refute new_digest == operator.token_digest

    assert {:error, :invalid_token} == Auth.authenticate_token(token)

    assert {:error, :unauthorized} ==
             Auth.verify_session_digest(%{
               "operator_id" => operator.id,
               "session_id" => operator.session_id,
               "token_digest" => operator.token_digest
             })

    assert_raise UnauthorizedError, fn ->
      Auth.authorize!(operator, :create_run, :project)
    end

    # Old rotated token remains scrubbed by Redactor
    assert Redactor.redact("leaked old=#{token}") == "leaked old=[REDACTED]"
  end

  test "Redactor scrubs operator.token, auth headers, PATs, env secrets, URL creds, and PEM keys",
       %{
         state_dir: dir
       } do
    token = LocalSession.read_operator_token(dir)
    secret_key_base = LocalSession.load_or_create_secret_key_base!(dir)

    sample = """
    operator=#{token}
    skb=#{secret_key_base}
    Authorization: Bearer supersecret_bearer_token_123456
    Proxy-Authorization: Basic dXNlcjpwYXNzd29yZDEyMw==
    Cookie: _beam_session=encrypted_cookie_payload
    AZURE_DEVOPS_PAT=ado_pat_secret_value_999
    API_KEY="my-secret-api-key"
    url=https://alice:s3cr3tpass@dev.azure.com/org/proj
    -----BEGIN RSA PRIVATE KEY-----
    MIIEpAIBAAKCAQEAtokenbodyline1
    MIIEpAIBAAKCAQEAtokenbodyline2
    -----END RSA PRIVATE KEY-----
    """

    redacted = Redactor.redact(sample)

    refute String.contains?(redacted, token)
    refute String.contains?(redacted, secret_key_base)
    refute String.contains?(redacted, "supersecret_bearer_token_123456")
    refute String.contains?(redacted, "dXNlcjpwYXNzd29yZDEyMw==")
    refute String.contains?(redacted, "encrypted_cookie_payload")
    refute String.contains?(redacted, "ado_pat_secret_value_999")
    refute String.contains?(redacted, "my-secret-api-key")
    refute String.contains?(redacted, "s3cr3tpass")
    refute String.contains?(redacted, "MIIEpAIBAAKCAQEAtokenbodyline1")
    assert String.contains?(redacted, "[REDACTED]")

    # Structured map redaction preserves token_digest while scrubbing sensitive keys
    digest = LocalSession.token_digest(dir)

    redacted_map =
      Redactor.redact(%{
        "token" => "raw_secret",
        "token_digest" => digest,
        "nested" => %{"authorization" => "Bearer xyz12345678", "note" => "saw #{token}"}
      })

    assert redacted_map["token"] == "[REDACTED]"
    assert redacted_map["token_digest"] == digest
    assert redacted_map["nested"]["authorization"] == "[REDACTED]"
    refute String.contains?(redacted_map["nested"]["note"], token)
  end

  test "Redactor.redact_and_truncate redacts before truncating and preserves valid UTF-8", %{
    state_dir: dir
  } do
    token = LocalSession.read_operator_token(dir)
    # Place token across the 40-byte truncation boundary + multi-byte UTF-8 glyphs
    input = "prefix-ééé-#{token}-suffix-more-data"

    result = Redactor.redact_and_truncate(input, 36)

    assert result.was_truncated == true
    assert result.byte_size <= 36
    assert String.valid?(result.content)
    refute String.contains?(result.content, String.slice(token, 0, 8))

    short = Redactor.redact_and_truncate("clean short output", 100)
    assert short.was_truncated == false
    assert short.content == "clean short output"
  end

  test "Logger primary filter prevents operator.token from appearing in logs", %{state_dir: dir} do
    token = LocalSession.read_operator_token(dir)
    Redactor.install_logger_filter()

    log_output =
      capture_log([level: :warning], fn ->
        Logger.warning("attempted unlock with #{token} and Bearer abcdefgh12345678")
      end)

    refute String.contains?(log_output, token)
    refute String.contains?(log_output, "abcdefgh12345678")
    assert String.contains?(log_output, "[REDACTED]")
  end

  test "Phoenix filter_parameters filters password, token, secret, pat, authorization, and api_key" do
    params = %{
      "password" => "super-secret-pw",
      "token" => "tok-123456",
      "secret" => "sec-123456",
      "pat" => "pat-123456",
      "authorization" => "Bearer xyz123",
      "api_key" => "ak-999999",
      "project_id" => "proj-1"
    }

    filtered = Phoenix.Logger.filter_values(params)

    for key <- ["password", "token", "secret", "pat", "authorization", "api_key"] do
      assert filtered[key] == "[FILTERED]"
    end

    assert filtered["project_id"] == "proj-1"
  end

  test "Redactor recursively redacts structs, case-insensitive bearer/basic/pat, bare TOKEN=/SECRET=/PAT=, and nested Logger meta, failing closed on filter errors" do
    # 1. Exception struct and URI struct redaction (preserving DateTime intact)
    now = DateTime.utc_now()

    err = %RuntimeError{
      message:
        "auth failed: bearer lowerCaseToken999 TOKEN=bare_tok_123 SECRET=bare_sec_456 PAT=bare_pat_789"
    }

    redacted_err = Redactor.redact(err)
    assert %RuntimeError{} = redacted_err
    refute redacted_err.message =~ "lowerCaseToken999"
    refute redacted_err.message =~ "bare_tok_123"
    refute redacted_err.message =~ "bare_sec_456"
    refute redacted_err.message =~ "bare_pat_789"
    assert redacted_err.message =~ "[REDACTED]"

    # Bare env pattern must not corrupt non-secret keys like token_digest= or COMPAT=
    safe_str = "token_digest=#{String.duplicate("a", 64)} COMPAT=enabled"
    assert Redactor.redact(safe_str) == safe_str

    # URI userinfo and MapSet redaction
    uri = URI.parse("https://alice:topsecretpass@dev.azure.com/org/proj")
    redacted_uri = Redactor.redact(uri)
    assert %URI{userinfo: "[REDACTED]"} = redacted_uri
    assert Redactor.redact(now) == now

    # Custom struct with sensitive field keys and nested maps
    op_struct = %Operator{
      id: "local_owner",
      session_id: "sess-1",
      role: :local_owner,
      token_digest: String.duplicate("b", 64)
    }

    assert Redactor.redact(op_struct) == op_struct

    # 2. Nested Logger metadata (including :crash_reason struct inside tuple)
    event = %{
      level: :error,
      msg: {:report, %{reason: %RuntimeError{message: "basic dXNlcjpzZWNyZXQxMjM="}}},
      meta: %{
        crash_reason:
          {%RuntimeError{message: "PAT=crash_pat_value_999"}, [{__MODULE__, :test, 0, []}]},
        nested: %{"api_key" => "secret_api_key_val", "info" => "pat inlinePatVal12345"}
      }
    }

    filtered = Redactor.logger_filter(event, [])
    {:report, %{reason: %RuntimeError{message: report_msg}}} = filtered.msg
    refute report_msg =~ "dXNlcjpzZWNyZXQxMjM="
    assert report_msg =~ "[REDACTED]"

    {%RuntimeError{message: crash_msg}, _st} = filtered.meta.crash_reason
    refute crash_msg =~ "crash_pat_value_999"
    assert crash_msg =~ "[REDACTED]"
    assert filtered.meta.nested["api_key"] == "[REDACTED]"
    refute filtered.meta.nested["info"] =~ "inlinePatVal12345"

    # 3. Fail-closed logger_filter on unexpected exception (never leaks raw event)
    malformed_event = %{
      level: :error,
      msg: {:string, "SUPER_SECRET_SHOULD_NOT_LEAK"},
      meta: :not_a_map
    }

    failed_closed = Redactor.logger_filter(malformed_event, [])
    {:string, fallback_msg} = failed_closed.msg
    refute fallback_msg =~ "SUPER_SECRET_SHOULD_NOT_LEAK"
    assert fallback_msg =~ "REDACTED_LOG_EVENT"
    assert failed_closed.meta[:redactor_filter_error] == true
  end
end
