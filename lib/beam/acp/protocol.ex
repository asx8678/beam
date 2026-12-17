defmodule Beam.ACP.Protocol.Buffer do
  @moduledoc """
  Pure NDJSON line accumulator enforcing `max_line_bytes` before buffering
  unbounded incomplete lines.
  """

  @default_max_line_bytes 2 * 1024 * 1024

  defstruct data: "", max_line_bytes: @default_max_line_bytes

  @type t :: %__MODULE__{
          data: binary(),
          max_line_bytes: pos_integer()
        }
end

defmodule Beam.ACP.Protocol do
  @moduledoc """
  Pure NDJSON JSON-RPC 2.0 protocol codec, frame accumulator, CLI v2/v3
  capability & config-option normalizer, request-ID classifier, and usage/credit
  metadata extractor for Kiro ACP.
  """

  alias Beam.ACP.Client.{Capabilities, ConfigTarget}
  alias Beam.ACP.Protocol.Buffer
  alias Beam.ACP.UsageReport
  alias Beam.Redactor

  @default_max_line_bytes 2 * 1024 * 1024
  @corrupt_preview_bytes 256

  @model_aliases %{
    "haiku_5_5" => [
      "haiku_5_5",
      "haiku-5.5",
      "haiku-5-5",
      "claude-haiku-5.5",
      "claude-haiku-5-5",
      "claude_haiku_5_5"
    ],
    "opus_5_5" => [
      "opus_5_5",
      "opus-5.5",
      "opus-5-5",
      "claude-opus-5.5",
      "claude-opus-5-5",
      "claude_opus_5_5"
    ]
  }

  @effort_categories MapSet.new([
                       "thought_level",
                       "reasoning_effort",
                       "effort",
                       "thinking_effort",
                       "reasoning"
                     ])

  # ---------------------------------------------------------------------------
  # Frame Accumulation & NDJSON Parsing
  # ---------------------------------------------------------------------------

  @spec default_max_line_bytes() :: pos_integer()
  def default_max_line_bytes, do: @default_max_line_bytes

  @spec new_buffer(keyword()) :: Buffer.t()
  def new_buffer(opts \\ []) do
    max_line_bytes = Keyword.get(opts, :max_line_bytes, @default_max_line_bytes)

    if not (is_integer(max_line_bytes) and max_line_bytes > 0) do
      raise ArgumentError, "max_line_bytes must be a positive integer"
    end

    %Buffer{data: "", max_line_bytes: max_line_bytes}
  end

  @doc """
  Feeds an arbitrary binary chunk from Port `stdout` into the NDJSON accumulator.

  Splits on `\\n`, trims trailing `\\r`, enforces `max_line_bytes` (including on
  incomplete lines without a trailing newline), and rejects any non-JSON or
  non-object line immediately with `{:protocol_error, {:corrupt_stdout, preview}}`.
  """
  @spec feed(Buffer.t(), binary()) ::
          {:ok, [term()], Buffer.t()}
          | {:error, {:frame_too_large, non_neg_integer(), pos_integer()}, Buffer.t()}
          | {:error, {:protocol_error, {:corrupt_stdout, String.t()}}, Buffer.t()}
  def feed(%Buffer{data: pending, max_line_bytes: max_bytes} = buffer, chunk)
      when is_binary(chunk) do
    combined = pending <> chunk

    case :binary.split(combined, "\n", [:global]) do
      [incomplete] ->
        if byte_size(incomplete) > max_bytes do
          {:error, {:frame_too_large, byte_size(incomplete), max_bytes}, %{buffer | data: ""}}
        else
          {:ok, [], %{buffer | data: incomplete}}
        end

      parts ->
        {complete_lines, [remainder]} = Enum.split(parts, -1)

        case parse_lines(complete_lines, max_bytes, []) do
          {:ok, messages} ->
            if byte_size(remainder) > max_bytes do
              {:error, {:frame_too_large, byte_size(remainder), max_bytes}, %{buffer | data: ""}}
            else
              {:ok, messages, %{buffer | data: remainder}}
            end

          {:error, reason} ->
            {:error, reason, %{buffer | data: ""}}
        end
    end
  end

  defp parse_lines([], _max_bytes, acc), do: {:ok, Enum.reverse(acc)}

  defp parse_lines([raw_line | rest], max_bytes, acc) do
    line = String.trim_trailing(raw_line, "\r")

    cond do
      byte_size(line) > max_bytes ->
        {:error, {:frame_too_large, byte_size(line), max_bytes}}

      line == "" ->
        parse_lines(rest, max_bytes, acc)

      true ->
        case Jason.decode(line) do
          {:ok, map} when is_map(map) ->
            parse_lines(rest, max_bytes, [classify_message(map) | acc])

          _ ->
            preview = Redactor.redact_and_truncate(line, @corrupt_preview_bytes).content
            {:error, {:protocol_error, {:corrupt_stdout, preview}}}
        end
    end
  end

  @doc """
  Classifies a decoded JSON-RPC 2.0 map into a tagged tuple for request-ID
  correlation and notification handling.
  """
  @spec classify_message(map()) ::
          {:response, term(), term()}
          | {:error_response, term(), map()}
          | {:request, term(), String.t(), map()}
          | {:notification, String.t(), map()}
          | {:unknown, map()}
  def classify_message(map) when is_map(map) do
    has_id = Map.has_key?(map, "id")
    id = Map.get(map, "id")
    method = Map.get(map, "method")

    cond do
      has_id and is_binary(method) ->
        {:request, id, method, Map.get(map, "params") || %{}}

      has_id and Map.has_key?(map, "error") ->
        {:error_response, id, Map.get(map, "error") || %{}}

      has_id and Map.has_key?(map, "result") ->
        {:response, id, Map.get(map, "result")}

      is_binary(method) ->
        {:notification, method, Map.get(map, "params") || %{}}

      true ->
        {:unknown, map}
    end
  end

  # ---------------------------------------------------------------------------
  # JSON-RPC 2.0 Encoders & ACP Request Builders
  # ---------------------------------------------------------------------------

  @spec encode_request(integer() | String.t(), String.t(), map()) :: binary()
  def encode_request(id, method, params \\ %{}) when is_binary(method) and is_map(params) do
    Jason.encode!(%{
      "jsonrpc" => "2.0",
      "id" => id,
      "method" => method,
      "params" => params
    }) <> "\n"
  end

  @spec encode_notification(String.t(), map()) :: binary()
  def encode_notification(method, params \\ %{}) when is_binary(method) and is_map(params) do
    Jason.encode!(%{
      "jsonrpc" => "2.0",
      "method" => method,
      "params" => params
    }) <> "\n"
  end

  @spec encode_response(integer() | String.t(), term()) :: binary()
  def encode_response(id, result) do
    Jason.encode!(%{
      "jsonrpc" => "2.0",
      "id" => id,
      "result" => result
    }) <> "\n"
  end

  @spec encode_error(integer() | String.t(), integer(), String.t(), term()) :: binary()
  def encode_error(id, code, message, data \\ nil)
      when is_integer(code) and is_binary(message) do
    error =
      %{"code" => code, "message" => message}
      |> then(fn err -> if is_nil(data), do: err, else: Map.put(err, "data", data) end)

    Jason.encode!(%{
      "jsonrpc" => "2.0",
      "id" => id,
      "error" => error
    }) <> "\n"
  end

  @doc """
  Builds an ACP `initialize` JSON-RPC request granting zero file-write and zero
  terminal/shell client capabilities unless `allow_workspace_write: true`.
  """
  @spec initialize_request(integer() | String.t(), keyword()) :: binary()
  def initialize_request(id, opts \\ []) do
    allow_write = Keyword.get(opts, :allow_workspace_write, false)

    default_caps = %{
      "fs" => %{
        "readTextFile" => allow_write,
        "writeTextFile" => allow_write
      },
      "terminal" => false
    }

    client_caps = Keyword.get(opts, :client_capabilities) || default_caps

    encode_request(id, "initialize", %{
      "protocolVersion" => Keyword.get(opts, :protocol_version, 1),
      "clientInfo" => %{
        "name" => "beam",
        "version" => "0.1.0"
      },
      "clientCapabilities" => client_caps
    })
  end

  @spec session_new_request(integer() | String.t(), String.t(), keyword()) :: binary()
  def session_new_request(id, cwd, opts \\ []) when is_binary(cwd) do
    params = %{
      "cwd" => cwd,
      "mcpServers" => Keyword.get(opts, :mcp_servers, [])
    }

    encode_request(id, "session/new", params)
  end

  @doc """
  Builds a CLI v2 `session/set_model` request.
  """
  @spec set_model_request(integer() | String.t(), String.t(), String.t()) :: binary()
  def set_model_request(id, session_id, model_id)
      when is_binary(session_id) and is_binary(model_id) do
    encode_request(id, "session/set_model", %{
      "sessionId" => session_id,
      "modelId" => model_id
    })
  end

  @doc """
  Builds a CLI v3 `session/set_config_option` request.
  """
  @spec set_config_option_request(integer() | String.t(), String.t(), String.t(), String.t()) ::
          binary()
  def set_config_option_request(id, session_id, config_id, value)
      when is_binary(session_id) and is_binary(config_id) and is_binary(value) do
    encode_request(id, "session/set_config_option", %{
      "sessionId" => session_id,
      "configId" => config_id,
      "value" => value
    })
  end

  @doc """
  Builds an ACP `session/prompt` request.
  """
  @spec session_prompt_request(integer() | String.t(), String.t(), String.t(), keyword()) ::
          binary()
  def session_prompt_request(id, session_id, prompt_text, opts \\ [])
      when is_binary(session_id) and is_binary(prompt_text) do
    blocks =
      case Keyword.get(opts, :system_context) do
        sys when is_binary(sys) and sys != "" ->
          [%{"type" => "text", "text" => sys}, %{"type" => "text", "text" => prompt_text}]

        _ ->
          [%{"type" => "text", "text" => prompt_text}]
      end

    params =
      %{
        "sessionId" => session_id,
        "prompt" => blocks
      }
      |> maybe_put("turnId", Keyword.get(opts, :turn_id))
      |> maybe_put("_meta", non_empty_map(Keyword.get(opts, :metadata)))

    encode_request(id, "session/prompt", params)
  end

  @doc """
  Builds an ACP `session/cancel` notification.
  """
  @spec session_cancel_notification(String.t(), String.t() | nil) :: binary()
  def session_cancel_notification(session_id, turn_id \\ nil) when is_binary(session_id) do
    params =
      %{"sessionId" => session_id}
      |> maybe_put("turnId", turn_id)

    encode_notification("session/cancel", params)
  end

  # ---------------------------------------------------------------------------
  # CLI v2 vs v3 Capability & Config Option Normalization
  # ---------------------------------------------------------------------------

  @doc """
  Parses `initialize` and `session/new` results into a normalized `%Capabilities{}`
  supporting both CLI v2 (`session/set_model`) and CLI v3 (`configOptions` +
  `session/set_config_option`).
  """
  @spec parse_capabilities(map(), map()) :: Capabilities.t()
  def parse_capabilities(init_result, session_new_result \\ %{})
      when is_map(init_result) and is_map(session_new_result) do
    agent_info = Map.get(init_result, "agentInfo") || %{}
    agent_caps = Map.get(init_result, "agentCapabilities") || %{}

    ext_methods =
      extract_extension_methods(agent_caps) ++
        extract_extension_methods(session_new_result)
      |> Enum.uniq()

    config_options =
      extract_config_options(session_new_result) ||
        extract_config_options(init_result) ||
        []

    has_v3_signals =
      config_options != [] or
        "session/set_config_option" in ext_methods or
        get_in(agent_caps, ["_meta", "kiro", "engineVersion"]) in ["v3", 3] or
        get_in(agent_caps, ["_meta", "kiro", "agentEngine"]) == "v3"

    has_v2_signals =
      Map.has_key?(session_new_result, "models") or
        "session/set_model" in ext_methods or
        map_size(agent_caps) > 0

    protocol_version =
      cond do
        has_v3_signals -> :v3
        has_v2_signals -> :v2
        true -> :unknown
      end

    session_id =
      Map.get(session_new_result, "sessionId") ||
        Map.get(session_new_result, "session_id")

    base_caps = %Capabilities{
      protocol_version: protocol_version,
      agent_name: Map.get(agent_info, "name"),
      agent_version: Map.get(agent_info, "version"),
      session_id: session_id,
      extension_methods: ext_methods,
      supports_config_options: protocol_version == :v3,
      supports_set_model: protocol_version == :v2 or "session/set_model" in ext_methods,
      raw_agent_capabilities: agent_caps
    }

    if protocol_version == :v3 do
      update_capabilities_from_config_options(base_caps, config_options)
    else
      apply_v2_models(base_caps, Map.get(session_new_result, "models"))
    end
  end

  @doc """
  Refreshes `%Capabilities{}` from a v3 `configOptions` list (or response map
  containing `"configOptions"`), re-discovering `model_config_id`,
  `effort_config_id`, `available_models`, `available_efforts`, and active values.
  """
  @spec update_capabilities_from_config_options(Capabilities.t(), [map()] | map()) ::
          Capabilities.t()
  def update_capabilities_from_config_options(%Capabilities{} = caps, result)
      when is_map(result) do
    case extract_config_options(result) do
      opts when is_list(opts) -> update_capabilities_from_config_options(caps, opts)
      nil -> caps
    end
  end

  def update_capabilities_from_config_options(%Capabilities{} = caps, config_options)
      when is_list(config_options) do
    model_opt = find_model_config_option(config_options)
    effort_opt = find_effort_config_option(config_options)

    available_models =
      if model_opt, do: extract_option_values(model_opt), else: caps.available_models

    active_model =
      if model_opt, do: extract_current_value(model_opt), else: caps.active_model

    model_config_id =
      if model_opt, do: extract_option_id(model_opt), else: caps.model_config_id

    effort_config_id =
      if effort_opt, do: extract_option_id(effort_opt), else: nil

    available_efforts =
      if effort_opt, do: extract_option_values(effort_opt), else: []

    active_effort =
      if effort_opt, do: extract_current_value(effort_opt), else: nil

    efforts_by_model =
      if is_binary(active_model) and available_efforts != [] do
        Map.put(caps.efforts_by_model, active_model, available_efforts)
      else
        caps.efforts_by_model
      end

    %{
      caps
      | protocol_version: :v3,
        supports_config_options: true,
        config_options: config_options,
        model_config_id: model_config_id,
        available_models: available_models,
        active_model: active_model,
        effort_config_id: effort_config_id,
        available_efforts: available_efforts,
        active_effort: active_effort,
        efforts_by_model: efforts_by_model
    }
  end

  @doc """
  Finds the model selector option inside v3 `configOptions`.
  """
  @spec find_model_config_option([map()]) :: map() | nil
  def find_model_config_option(config_options) when is_list(config_options) do
    Enum.find(config_options, fn opt ->
      is_map(opt) and
        (downcase(Map.get(opt, "category")) == "model" or
           downcase(extract_option_id(opt)) in ["model", "model_id", "modelid"])
    end)
  end

  @doc """
  Dynamically discovers the reasoning-effort option inside v3 `configOptions`
  without hardcoding a single wire `configId`.
  """
  @spec find_effort_config_option([map()]) :: map() | nil
  def find_effort_config_option(config_options) when is_list(config_options) do
    Enum.find(config_options, fn opt ->
      if is_map(opt) do
        cat = downcase(Map.get(opt, "category"))
        id = downcase(extract_option_id(opt))
        name = downcase(Map.get(opt, "name"))

        MapSet.member?(@effort_categories, cat) or
          String.contains?(id, "effort") or
          String.contains?(id, "thought") or
          String.contains?(id, "reasoning") or
          String.contains?(name, "effort") or
          String.contains?(name, "reasoning")
      else
        false
      end
    end)
  end

  @doc """
  Normalizes shorthand targets such as `"haiku_max"` into canonical
  `%ConfigTarget{model: "haiku_5_5", effort: "max"}`.
  """
  @spec normalize_target(ConfigTarget.t()) :: ConfigTarget.t()
  def normalize_target(%ConfigTarget{model: "haiku_max", effort: effort} = target)
      when effort in [nil, "", "default"] do
    %{target | model: "haiku_5_5", effort: "max"}
  end

  def normalize_target(%ConfigTarget{model: "haiku_max"} = target) do
    %{target | model: "haiku_5_5"}
  end

  def normalize_target(%ConfigTarget{effort: nil} = target) do
    %{target | effort: "default"}
  end

  def normalize_target(%ConfigTarget{} = target), do: target

  @doc """
  Resolves a requested canonical model (e.g. `"haiku_5_5"`, `"opus_5_5"`) or
  wire slug against the peer's advertised `available_models`.
  """
  @spec resolve_wire_model(String.t(), [String.t()]) :: {:ok, String.t()} | :not_found
  def resolve_wire_model(requested, available_models)
      when is_binary(requested) and is_list(available_models) do
    cond do
      requested in available_models ->
        {:ok, requested}

      true ->
        aliases = canonical_aliases_for(requested)

        case Enum.find(available_models, fn candidate ->
               downcase(candidate) in aliases or
                 normalize_model_slug(candidate) == normalize_model_slug(requested)
             end) do
          nil -> :not_found
          matched -> {:ok, matched}
        end
    end
  end

  @doc """
  Returns true when `active_model` matches `requested_model` directly or via
  known canonical alias equivalence.
  """
  @spec model_matches?(String.t() | nil, String.t() | nil) :: boolean()
  def model_matches?(nil, _), do: false
  def model_matches?(_, nil), do: false

  def model_matches?(requested, active) when is_binary(requested) and is_binary(active) do
    requested == active or
      downcase(active) in canonical_aliases_for(requested) or
      normalize_model_slug(requested) == normalize_model_slug(active)
  end

  @doc """
  Returns true when `active_effort` matches `requested_effort`.
  """
  @spec effort_matches?(String.t() | nil, String.t() | nil) :: boolean()
  def effort_matches?(requested, active) when requested in [nil, "", "default"] do
    active in [nil, "", "default", "medium", "normal", "standard"]
  end

  def effort_matches?(requested, active) when is_binary(requested) and is_binary(active) do
    downcase(requested) == downcase(active)
  end

  def effort_matches?(_, _), do: false

  # ---------------------------------------------------------------------------
  # Usage, Stream & Throttle Extraction
  # ---------------------------------------------------------------------------

  @doc """
  Extracts `%UsageReport{}` from a v2 `_kiro.dev/metadata` notification payload
  or a v3 `session/prompt` result map.
  """
  @spec extract_usage(map(), keyword()) :: UsageReport.t() | nil
  def extract_usage(payload, opts \\ [])

  def extract_usage(payload, opts) when is_map(payload) do
    usage_map =
      Map.get(payload, "usage") ||
        get_in(payload, ["_meta", "usage"]) ||
        get_in(payload, ["_meta", "kiro", "usage"]) ||
        Map.get(payload, "metadata") ||
        payload

    if is_map(usage_map) and has_usage_fields?(usage_map) do
      input_tokens = get_int(usage_map, ["inputTokens", "input_tokens", "promptTokens"])
      output_tokens = get_int(usage_map, ["outputTokens", "output_tokens", "completionTokens"])

      reported_credits =
        get_number(usage_map, ["credits", "reportedCredits", "reported_credits", "creditUsage"])

      reported_micros =
        case get_int(usage_map, ["creditsMicros", "credits_micros", "reportedCreditsMicros"]) do
          micros when is_integer(micros) and micros >= 0 ->
            micros

          _ ->
            if is_number(reported_credits), do: round(reported_credits * 1_000_000), else: nil
        end

      provider_usage_id =
        get_string(usage_map, ["usageId", "usage_id", "providerUsageId", "provider_usage_id"])

      raw_status =
        get_string(usage_map, ["meteringStatus", "metering_status"]) ||
          if(Map.get(usage_map, "meteringDelayed") == true or
               Map.get(usage_map, "metering_delayed") == true,
             do: "pending",
             else: nil)

      metering_status =
        cond do
          raw_status in ["pending", "delayed", "delayed_pending"] -> :pending
          raw_status in ["reported", "final", "reported_final"] -> :reported
          is_integer(reported_micros) -> :reported
          true -> :unavailable
        end

      %UsageReport{
        model: get_string(usage_map, ["model", "modelId", "model_id"]) || Keyword.get(opts, :model),
        effort:
          get_string(usage_map, ["effort", "reasoningEffort", "reasoning_effort"]) ||
            Keyword.get(opts, :effort),
        input_tokens: input_tokens,
        output_tokens: output_tokens,
        reported_credits: reported_credits,
        reported_credits_micros: reported_micros,
        provider_usage_id: provider_usage_id,
        metering_status: metering_status
      }
    else
      nil
    end
  end

  def extract_usage(_, _), do: nil

  @doc """
  Extracts text deltas from ACP streaming notifications (`session/update`).
  """
  @spec extract_notification_text(String.t(), map()) :: String.t() | nil
  def extract_notification_text("session/update", params) when is_map(params) do
    update = Map.get(params, "update") || params

    cond do
      is_binary(get_in(update, ["content", "text"])) ->
        get_in(update, ["content", "text"])

      is_binary(Map.get(update, "text")) ->
        Map.get(update, "text")

      is_binary(Map.get(update, "delta")) ->
        Map.get(update, "delta")

      true ->
        nil
    end
  end

  def extract_notification_text(_method, _params), do: nil

  @doc """
  Extracts final response text from a `session/prompt` result map, falling back
  to accumulated streamed chunks.
  """
  @spec extract_prompt_result_text(map(), [String.t()]) :: String.t()
  def extract_prompt_result_text(result, streamed_texts \\ []) when is_map(result) do
    cond do
      is_binary(Map.get(result, "text")) and Map.get(result, "text") != "" ->
        Map.get(result, "text")

      is_binary(Map.get(result, "output")) and Map.get(result, "output") != "" ->
        Map.get(result, "output")

      is_list(Map.get(result, "content")) ->
        result
        |> Map.get("content")
        |> Enum.map(fn
          %{"text" => text} when is_binary(text) -> text
          text when is_binary(text) -> text
          _ -> ""
        end)
        |> Enum.join()

      streamed_texts != [] ->
        Enum.join(streamed_texts)

      true ->
        ""
    end
  end

  @doc """
  Attempts to decode a JSON object from response text (including fenced `json`
  code blocks). Returns `nil` when plain text is returned.
  """
  @spec maybe_decode_structured(String.t()) :: map() | nil
  def maybe_decode_structured(text) when is_binary(text) do
    trimmed = String.trim(text)

    candidate =
      case Regex.run(~r/\A```(?:json)?\s*\n([\s\S]*?)\n```\z/, trimmed) do
        [_, inner] -> String.trim(inner)
        _ -> trimmed
      end

    case Jason.decode(candidate) do
      {:ok, map} when is_map(map) -> map
      _ -> nil
    end
  end

  def maybe_decode_structured(_), do: nil

  @doc """
  Detects rate-limit / HTTP 429 throttling in a JSON-RPC error object.
  """
  @spec rate_limited_error?(map()) :: {:throttled, non_neg_integer()} | :not_throttled
  def rate_limited_error?(error) when is_map(error) do
    code = Map.get(error, "code")
    msg = downcase(Map.get(error, "message"))
    data = Map.get(error, "data") || %{}
    http_status = if is_map(data), do: Map.get(data, "httpStatus") || Map.get(data, "status")

    is_throttled =
      code in [429, -32029, -32042] or
        http_status == 429 or
        String.contains?(msg, "429") or
        String.contains?(msg, "rate limit") or
        String.contains?(msg, "rate_limit") or
        String.contains?(msg, "throttl") or
        String.contains?(msg, "too many requests")

    if is_throttled do
      retry_ms =
        cond do
          is_map(data) and is_integer(Map.get(data, "retryAfterMs")) ->
            Map.get(data, "retryAfterMs")

          is_map(data) and is_integer(Map.get(data, "retry_after_ms")) ->
            Map.get(data, "retry_after_ms")

          is_map(data) and is_number(Map.get(data, "retryAfter")) ->
            round(Map.get(data, "retryAfter") * 1000)

          true ->
            1_000
        end

      {:throttled, max(retry_ms, 0)}
    else
      :not_throttled
    end
  end

  def rate_limited_error?(_), do: :not_throttled

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp extract_extension_methods(map) when is_map(map) do
    candidates = [
      get_in(map, ["_meta", "kiro", "extensionMethods"]),
      get_in(map, ["_meta", "extensionMethods"]),
      Map.get(map, "extensionMethods")
    ]

    candidates
    |> Enum.find(&is_list/1)
    |> case do
      list when is_list(list) -> Enum.filter(list, &is_binary/1)
      _ -> []
    end
  end

  defp extract_config_options(map) when is_map(map) do
    cond do
      is_list(Map.get(map, "configOptions")) ->
        Map.get(map, "configOptions")

      is_list(get_in(map, ["agentCapabilities", "configOptions"])) ->
        get_in(map, ["agentCapabilities", "configOptions"])

      is_list(Map.get(map, "config_options")) ->
        Map.get(map, "config_options")

      true ->
        nil
    end
  end

  defp apply_v2_models(%Capabilities{} = caps, nil), do: caps

  defp apply_v2_models(%Capabilities{} = caps, models_map) when is_map(models_map) do
    raw_models =
      Map.get(models_map, "availableModels") ||
        Map.get(models_map, "available_models") ||
        Map.get(models_map, "models") ||
        []

    available =
      Enum.flat_map(raw_models, fn
        %{"modelId" => id} when is_binary(id) -> [id]
        %{"id" => id} when is_binary(id) -> [id]
        %{"value" => id} when is_binary(id) -> [id]
        id when is_binary(id) -> [id]
        _ -> []
      end)

    active =
      Map.get(models_map, "currentModelId") ||
        Map.get(models_map, "current_model_id") ||
        Map.get(models_map, "activeModel")

    %{
      caps
      | supports_set_model: true,
        available_models: available,
        active_model: active
    }
  end

  defp apply_v2_models(%Capabilities{} = caps, models_list) when is_list(models_list) do
    apply_v2_models(caps, %{"availableModels" => models_list})
  end

  defp apply_v2_models(caps, _), do: caps

  defp extract_option_id(opt) when is_map(opt) do
    Map.get(opt, "id") || Map.get(opt, "configId") || Map.get(opt, "config_id")
  end

  defp extract_current_value(opt) when is_map(opt) do
    val =
      Map.get(opt, "currentValue") ||
        Map.get(opt, "current_value") ||
        Map.get(opt, "value")

    if is_binary(val), do: val, else: nil
  end

  defp extract_option_values(opt) when is_map(opt) do
    raw = Map.get(opt, "options") || Map.get(opt, "values") || []

    Enum.flat_map(raw, fn
      %{"value" => v} when is_binary(v) -> [v]
      %{"id" => v} when is_binary(v) -> [v]
      v when is_binary(v) -> [v]
      _ -> []
    end)
  end

  defp canonical_aliases_for(requested) do
    norm = downcase(requested)

    case Enum.find(@model_aliases, fn {canonical, list} ->
           canonical == norm or norm in list
         end) do
      {_canonical, list} -> list
      nil -> [norm]
    end
  end

  defp normalize_model_slug(slug) when is_binary(slug) do
    slug
    |> String.downcase()
    |> String.replace_prefix("claude-", "")
    |> String.replace_prefix("claude_", "")
    |> String.replace(~r/[-.\s]+/, "_")
  end

  defp has_usage_fields?(map) do
    keys = [
      "inputTokens",
      "input_tokens",
      "promptTokens",
      "outputTokens",
      "output_tokens",
      "completionTokens",
      "credits",
      "reportedCredits",
      "reported_credits",
      "creditUsage",
      "creditsMicros",
      "credits_micros",
      "meteringStatus",
      "metering_status",
      "meteringDelayed",
      "metering_delayed"
    ]

    Enum.any?(keys, &Map.has_key?(map, &1))
  end

  defp get_int(map, keys) do
    Enum.find_value(keys, fn k ->
      case Map.get(map, k) do
        n when is_integer(n) -> n
        _ -> nil
      end
    end)
  end

  defp get_number(map, keys) do
    Enum.find_value(keys, fn k ->
      case Map.get(map, k) do
        n when is_number(n) -> n
        _ -> nil
      end
    end)
  end

  defp get_string(map, keys) do
    Enum.find_value(keys, fn k ->
      case Map.get(map, k) do
        s when is_binary(s) and s != "" -> s
        _ -> nil
      end
    end)
  end

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, val), do: Map.put(map, key, val)

  defp non_empty_map(map) when is_map(map) and map_size(map) > 0, do: map
  defp non_empty_map(_), do: nil

  defp downcase(s) when is_binary(s), do: String.downcase(s)
  defp downcase(_), do: ""
end
