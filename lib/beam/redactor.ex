defmodule Beam.Redactor do
  @moduledoc """
  Redacts operator tokens, HTTP authorization/cookie headers, connector PATs,
  environment secrets, URL credentials, and PEM private keys from strings,
  structured payloads, artifacts, and Logger output, and enforces UTF-8-safe
  byte caps with truncation tracking.
  """

  use GenServer

  @table :beam_redactor_secrets
  @replacement "[REDACTED]"
  @default_max_bytes 262_144
  @truncation_marker "\n...[truncated]"

  @sensitive_keys MapSet.new([
                    "token",
                    "operator_token",
                    "access_token",
                    "refresh_token",
                    "auth_token",
                    "api_token",
                    "kiro_token",
                    "secret",
                    "secret_key",
                    "secret_key_base",
                    "client_secret",
                    "password",
                    "passwd",
                    "api_key",
                    "private_key",
                    "authorization",
                    "proxy_authorization",
                    "proxy-authorization",
                    "cookie",
                    "set-cookie",
                    "set_cookie",
                    "pat",
                    "ado_pat",
                    "azure_devops_pat"
                  ])

  @pem_regex ~r/-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----/m
  @auth_header_regex ~r/\b((?:Proxy-)?Authorization\s*:\s*)(?:Bearer|Basic|Token|PAT|Digest)\s+[^\r\n]+/i
  @cookie_header_regex ~r/\b((?:Set-)?Cookie\s*:\s*)[^\r\n]+/i
  @bearer_inline_regex ~r/\b(Bearer|Basic|PAT)\s+[A-Za-z0-9._~+\/=-]{8,}/i
  @url_creds_regex ~r/([a-zA-Z][a-zA-Z0-9+.-]*:\/\/)([^:@\/\s]+):([^@\/\s]+)@/
  @env_secret_regex ~r/\b((?:[A-Z0-9_]+(?:_PAT|_SECRET|_TOKEN)|[A-Z0-9_]*(?:API_KEY|API_TOKEN|ACCESS_TOKEN|REFRESH_TOKEN|AUTH_TOKEN|OPERATOR_TOKEN|KIRO_TOKEN|SECRET_KEY_BASE|SECRET_KEY|CLIENT_SECRET|PRIVATE_KEY|PASSWORD|PASSWD|AZURE_DEVOPS_PAT|ADO_PAT)|PAT|SECRET|TOKEN)\s*[:=]\s*)(?:"[^"\r\n]*"|'[^'\r\n]*'|[^\s,;'"}\]]+)/i
  @known_token_regex ~r/\b(?:ghp_[A-Za-z0-9]{20,}|gho_[A-Za-z0-9]{20,}|ghu_[A-Za-z0-9]{20,}|ghs_[A-Za-z0-9]{20,}|ghr_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|AKIA[0-9A-Z]{16}|sk-[A-Za-z0-9_-]{20,}|xox[baprs]-[A-Za-z0-9-]{10,})\b/

  # ---------------------------------------------------------------------------
  # Supervision & Secret Registry
  # ---------------------------------------------------------------------------

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(_opts) do
    ensure_table()
    register_persisted_local_secrets()
    install_logger_filter()
    {:ok, %{}}
  end

  defp register_persisted_local_secrets do
    case Application.get_env(:beam, :state_dir) || System.get_env("BEAM_STATE_DIR") do
      dir when is_binary(dir) and dir != "" ->
        for filename <- ["secret_key_base", "operator.token"] do
          case File.read(Path.join(dir, filename)) do
            {:ok, content} -> register_secret(content)
            _ -> :ok
          end
        end

      _ ->
        :ok
    end
  end

  @doc """
  Registers a literal secret value (such as `operator.token`, `secret_key_base`,
  or a connector PAT) so every call to `redact/1` and Logger filter scrubs it.
  """
  @spec register_secret(String.t() | nil) :: :ok
  def register_secret(secret) when is_binary(secret) do
    trimmed = String.trim(secret)

    if byte_size(trimmed) >= 6 do
      ensure_table()
      :ets.insert(@table, {trimmed})
    end

    :ok
  end

  def register_secret(_), do: :ok

  @doc """
  Removes a previously registered literal secret from the runtime registry.
  """
  @spec unregister_secret(String.t()) :: :ok
  def unregister_secret(secret) when is_binary(secret) do
    if :ets.whereis(@table) != :undefined do
      :ets.delete(@table, String.trim(secret))
    end

    :ok
  end

  @doc """
  Returns registered secret strings sorted longest-first for safe scrubbing.
  """
  @spec registered_secrets() :: [String.t()]
  def registered_secrets do
    case :ets.whereis(@table) do
      :undefined ->
        []

      _tid ->
        :ets.tab2list(@table)
        |> Enum.map(fn {secret} -> secret end)
        |> Enum.sort_by(&byte_size/1, :desc)
    end
  end

  @doc """
  Installs the Erlang `:logger` primary filter idempotently.
  """
  @spec install_logger_filter() :: :ok
  def install_logger_filter do
    case :logger.add_primary_filter(:beam_redactor, {&__MODULE__.logger_filter/2, []}) do
      :ok -> :ok
      {:error, {:already_exist, :beam_redactor}} -> :ok
      _ -> :ok
    end
  end

  # ---------------------------------------------------------------------------
  # Public Redaction & Truncation API
  # ---------------------------------------------------------------------------

  @doc """
  Redacts registered secrets and credential patterns from binaries, maps,
  structs, lists, and tuples.
  """
  @spec redact(term()) :: term()
  def redact(binary) when is_binary(binary) do
    binary
    |> scrub_registered_secrets()
    |> scrub_patterns()
  end

  def redact(%DateTime{} = dt), do: dt
  def redact(%NaiveDateTime{} = dt), do: dt
  def redact(%Date{} = d), do: d
  def redact(%Time{} = t), do: t
  def redact(%Regex{} = re), do: re

  def redact(%MapSet{} = set) do
    set
    |> MapSet.to_list()
    |> Enum.map(&redact/1)
    |> MapSet.new()
  end

  def redact(%URI{} = uri) do
    uri
    |> redact_struct_fields()
    |> then(fn redacted ->
      if is_binary(redacted.userinfo) and redacted.userinfo != "" do
        %{redacted | userinfo: @replacement}
      else
        redacted
      end
    end)
  end

  def redact(%_{} = struct) do
    redact_struct_fields(struct)
  end

  def redact(map) when is_map(map) do
    Map.new(map, fn {k, v} ->
      if sensitive_key?(k) do
        {k, @replacement}
      else
        {k, redact(v)}
      end
    end)
  end

  def redact(list) when is_list(list) do
    if Keyword.keyword?(list) do
      Enum.map(list, fn {k, v} ->
        if sensitive_key?(k), do: {k, @replacement}, else: {k, redact(v)}
      end)
    else
      Enum.map(list, &redact/1)
    end
  end

  def redact(tuple) when is_tuple(tuple) do
    tuple
    |> Tuple.to_list()
    |> Enum.map(&redact/1)
    |> List.to_tuple()
  end

  def redact(other), do: other

  @doc """
  Redacts `binary` FIRST (so secrets straddling the byte limit cannot partially
  leak), then enforces `max_bytes` with UTF-8-safe truncation.

  Returns `%{content, was_truncated, original_bytes, byte_size}`.
  """
  @spec redact_and_truncate(String.t(), pos_integer()) :: %{
          content: String.t(),
          was_truncated: boolean(),
          original_bytes: non_neg_integer(),
          byte_size: non_neg_integer()
        }
  def redact_and_truncate(binary, max_bytes \\ @default_max_bytes)
      when is_binary(binary) and is_integer(max_bytes) and max_bytes > 0 do
    original_bytes = byte_size(binary)
    redacted = redact(binary)
    {content, was_truncated} = truncate(redacted, max_bytes)

    %{
      content: content,
      was_truncated: was_truncated,
      original_bytes: original_bytes,
      byte_size: byte_size(content)
    }
  end

  @doc """
  Truncates `binary` to at most `max_bytes` bytes without splitting UTF-8 codepoints.
  Returns `{result, was_truncated}`.
  """
  @spec truncate(String.t(), pos_integer()) :: {String.t(), boolean()}
  def truncate(binary, max_bytes)
      when is_binary(binary) and is_integer(max_bytes) and max_bytes > 0 do
    if byte_size(binary) <= max_bytes do
      {binary, false}
    else
      marker_size = byte_size(@truncation_marker)

      truncated =
        if max_bytes > marker_size do
          utf8_prefix_bytes(binary, max_bytes - marker_size) <> @truncation_marker
        else
          utf8_prefix_bytes(binary, max_bytes)
        end

      {truncated, true}
    end
  end

  # ---------------------------------------------------------------------------
  # Erlang :logger Primary Filter
  # ---------------------------------------------------------------------------

  @doc false
  def logger_filter(%{msg: msg} = log_event, _opts) do
    meta = Map.get(log_event, :meta, %{})

    log_event
    |> Map.put(:msg, redact_logger_msg(msg))
    |> Map.put(:meta, redact_logger_meta(meta))
  rescue
    _ ->
      %{
        level: Map.get(log_event, :level, :error),
        msg: {:string, "[REDACTED_LOG_EVENT: redactor_filter_error]"},
        meta: safe_fallback_meta(Map.get(log_event, :meta))
      }
  end

  def logger_filter(log_event, _opts) when is_map(log_event) do
    %{
      level: Map.get(log_event, :level, :error),
      msg: {:string, "[REDACTED_LOG_EVENT]"},
      meta: safe_fallback_meta(Map.get(log_event, :meta))
    }
  end

  def logger_filter(_log_event, _opts), do: :stop

  defp redact_logger_msg({:string, chardata}) do
    {:string, chardata |> IO.chardata_to_string() |> redact()}
  rescue
    _ -> {:string, "[REDACTED_LOG_MESSAGE]"}
  end

  defp redact_logger_msg({:report, report}) do
    {:report, redact(report)}
  end

  defp redact_logger_msg({format, args}) when is_list(args) do
    formatted =
      format
      |> :io_lib.format(args)
      |> IO.chardata_to_string()
      |> redact()

    {:string, formatted}
  rescue
    _ -> {:string, "[REDACTED_LOG_MESSAGE]"}
  end

  defp redact_logger_msg(_other), do: {:string, "[REDACTED_LOG_MESSAGE]"}

  defp redact_logger_meta(meta) when is_map(meta) do
    Map.new(meta, fn {k, v} ->
      if sensitive_key?(k) do
        {k, @replacement}
      else
        {k, redact(v)}
      end
    end)
  end

  defp safe_fallback_meta(meta) when is_map(meta) do
    meta
    |> Map.take([:time, :pid, :gl, :erl_level, :domain])
    |> Map.put(:redactor_filter_error, true)
  end

  defp safe_fallback_meta(_), do: %{redactor_filter_error: true}

  defp redact_struct_fields(struct) do
    struct
    |> Map.from_struct()
    |> Enum.reduce(struct, fn {k, v}, acc ->
      redacted_val =
        if sensitive_key?(k) do
          @replacement
        else
          redact(v)
        end

      Map.put(acc, k, redacted_val)
    end)
  end

  # ---------------------------------------------------------------------------
  # Internal Scrubbing Helpers
  # ---------------------------------------------------------------------------

  defp ensure_table do
    case :ets.whereis(@table) do
      :undefined ->
        try do
          :ets.new(@table, [:named_table, :public, :set, read_concurrency: true])
        rescue
          ArgumentError -> @table
        end

      _tid ->
        @table
    end
  end

  defp scrub_registered_secrets(text) do
    Enum.reduce(registered_secrets(), text, fn secret, acc ->
      if String.contains?(acc, secret) do
        String.replace(acc, secret, @replacement)
      else
        acc
      end
    end)
  end

  defp scrub_patterns(text) do
    text
    |> then(&Regex.replace(@pem_regex, &1, @replacement))
    |> then(&Regex.replace(@auth_header_regex, &1, "\\1#{@replacement}"))
    |> then(&Regex.replace(@cookie_header_regex, &1, "\\1#{@replacement}"))
    |> then(&Regex.replace(@bearer_inline_regex, &1, "\\1 #{@replacement}"))
    |> then(&Regex.replace(@url_creds_regex, &1, "\\1#{@replacement}@"))
    |> then(&Regex.replace(@env_secret_regex, &1, "\\1#{@replacement}"))
    |> then(&Regex.replace(@known_token_regex, &1, @replacement))
  end

  defp sensitive_key?(key) when is_atom(key), do: key |> Atom.to_string() |> sensitive_key?()

  defp sensitive_key?(key) when is_binary(key) do
    normalized = String.downcase(key)
    MapSet.member?(@sensitive_keys, normalized)
  end

  defp sensitive_key?(_), do: false

  defp utf8_prefix_bytes(_binary, max_bytes) when max_bytes <= 0, do: ""

  defp utf8_prefix_bytes(binary, max_bytes) do
    do_utf8_prefix(binary, max_bytes, 0)
  end

  defp do_utf8_prefix(binary, max_bytes, acc) do
    case binary do
      <<_::binary-size(^acc), rest::binary>> ->
        case String.next_codepoint(rest) do
          {cp, _tail} ->
            cp_size = byte_size(cp)

            if acc + cp_size <= max_bytes do
              do_utf8_prefix(binary, max_bytes, acc + cp_size)
            else
              binary_part(binary, 0, acc)
            end

          nil ->
            binary_part(binary, 0, acc)
        end
    end
  end
end
