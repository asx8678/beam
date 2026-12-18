defmodule Beam.ACP.Protocol.Framing do
  @moduledoc false
  alias Beam.ACP.Protocol.Metering
  alias Beam.ACP.Client.Capabilities
  alias Beam.ACP.Client.ConfigTarget
  alias Beam.ACP.Protocol.Buffer
  alias Beam.Redactor
  @default_max_line_bytes 2 * 1024 * 1024
  @corrupt_preview_bytes 256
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

  def default_max_line_bytes, do: @default_max_line_bytes

  def new_buffer(opts \\ []) do
    max_line_bytes = Keyword.get(opts, :max_line_bytes, @default_max_line_bytes)

    if not (is_integer(max_line_bytes) and max_line_bytes > 0) do
      raise ArgumentError, "max_line_bytes must be a positive integer"
    end

    %Buffer{data: "", max_line_bytes: max_line_bytes}
  end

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

  def encode_request(id, method, params \\ %{}) when is_binary(method) and is_map(params) do
    Jason.encode!(%{
      "jsonrpc" => "2.0",
      "id" => id,
      "method" => method,
      "params" => params
    }) <> "\n"
  end

  def encode_notification(method, params \\ %{}) when is_binary(method) and is_map(params) do
    Jason.encode!(%{
      "jsonrpc" => "2.0",
      "method" => method,
      "params" => params
    }) <> "\n"
  end

  def encode_response(id, result) do
    Jason.encode!(%{
      "jsonrpc" => "2.0",
      "id" => id,
      "result" => result
    }) <> "\n"
  end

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

  def session_new_request(id, cwd, opts \\ []) when is_binary(cwd) do
    params = %{
      "cwd" => cwd,
      "mcpServers" => Keyword.get(opts, :mcp_servers, [])
    }

    encode_request(id, "session/new", params)
  end

  def set_model_request(id, session_id, model_id)
      when is_binary(session_id) and is_binary(model_id) do
    encode_request(id, "session/set_model", %{
      "sessionId" => session_id,
      "modelId" => model_id
    })
  end

  def set_config_option_request(id, session_id, config_id, value)
      when is_binary(session_id) and is_binary(config_id) and is_binary(value) do
    encode_request(id, "session/set_config_option", %{
      "sessionId" => session_id,
      "configId" => config_id,
      "value" => value
    })
  end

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
      |> Metering.maybe_put("turnId", Keyword.get(opts, :turn_id))
      |> Metering.maybe_put(
        "_meta",
        Metering.non_empty_map(Keyword.get(opts, :metadata))
      )

    encode_request(id, "session/prompt", params)
  end

  def session_cancel_notification(session_id, turn_id \\ nil) when is_binary(session_id) do
    params =
      %{"sessionId" => session_id}
      |> Metering.maybe_put("turnId", turn_id)

    encode_notification("session/cancel", params)
  end

  # ---------------------------------------------------------------------------
  # CLI v2 vs v3 Capability & Config Option Normalization
  # ---------------------------------------------------------------------------

  def parse_capabilities(init_result, session_new_result \\ %{})
      when is_map(init_result) and is_map(session_new_result) do
    agent_info = Map.get(init_result, "agentInfo") || %{}
    agent_caps = Map.get(init_result, "agentCapabilities") || %{}

    ext_methods =
      (Metering.extract_extension_methods(agent_caps) ++
         Metering.extract_extension_methods(session_new_result))
      |> Enum.uniq()

    config_options =
      Metering.extract_config_options(session_new_result) ||
        Metering.extract_config_options(init_result) ||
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
      Metering.apply_v2_models(base_caps, Map.get(session_new_result, "models"))
    end
  end

  def refresh_capabilities_from_config_options(%Capabilities{} = caps, result)
      when is_map(result) do
    case Metering.extract_config_options(result) do
      opts when is_list(opts) and opts != [] ->
        {:ok, apply_config_options(caps, opts, strict_active?: true)}

      _ ->
        {:error, :missing_config_options}
    end
  end

  def refresh_capabilities_from_config_options(%Capabilities{}, _other) do
    {:error, :missing_config_options}
  end

  def update_capabilities_from_config_options(%Capabilities{} = caps, result)
      when is_map(result) do
    case Metering.extract_config_options(result) do
      opts when is_list(opts) -> apply_config_options(caps, opts, strict_active?: true)
      nil -> %{caps | active_model: nil, active_effort: nil}
    end
  end

  def update_capabilities_from_config_options(%Capabilities{} = caps, config_options)
      when is_list(config_options) do
    apply_config_options(caps, config_options, strict_active?: false)
  end

  defp apply_config_options(%Capabilities{} = caps, config_options, opts) do
    strict_active? = Keyword.get(opts, :strict_active?, false)
    model_opt = find_model_config_option(config_options)
    effort_opt = find_effort_config_option(config_options)

    available_models =
      if model_opt,
        do: Metering.extract_option_values(model_opt),
        else: caps.available_models

    active_model =
      cond do
        model_opt -> Metering.extract_current_value(model_opt)
        strict_active? -> nil
        true -> caps.active_model
      end

    model_config_id =
      if model_opt,
        do: Metering.extract_option_id(model_opt),
        else: caps.model_config_id

    effort_config_id =
      if effort_opt, do: Metering.extract_option_id(effort_opt), else: nil

    available_efforts =
      if effort_opt, do: Metering.extract_option_values(effort_opt), else: []

    active_effort =
      if effort_opt, do: Metering.extract_current_value(effort_opt), else: nil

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

  def find_model_config_option(config_options) when is_list(config_options) do
    Enum.find(config_options, fn opt ->
      is_map(opt) and
        (Metering.downcase(Map.get(opt, "category")) == "model" or
           Metering.downcase(Metering.extract_option_id(opt)) in [
             "model",
             "model_id",
             "modelid"
           ])
    end)
  end

  def find_effort_config_option(config_options) when is_list(config_options) do
    Enum.find(config_options, fn opt ->
      if is_map(opt) do
        cat = Metering.downcase(Map.get(opt, "category"))

        id =
          Metering.downcase(Metering.extract_option_id(opt))

        name = Metering.downcase(Map.get(opt, "name"))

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

  def resolve_wire_model(requested, available_models)
      when is_binary(requested) and is_list(available_models) do
    cond do
      requested in available_models ->
        {:ok, requested}

      true ->
        aliases = Metering.canonical_aliases_for(requested)

        case Enum.find(available_models, fn candidate ->
               Metering.downcase(candidate) in aliases or
                 Metering.normalize_model_slug(candidate) ==
                   Metering.normalize_model_slug(requested)
             end) do
          nil -> :not_found
          matched -> {:ok, matched}
        end
    end
  end

  def model_matches?(nil, _), do: false

  def model_matches?(_, nil), do: false

  def model_matches?(requested, active) when is_binary(requested) and is_binary(active) do
    requested == active or
      Metering.downcase(active) in Metering.canonical_aliases_for(requested) or
      Metering.normalize_model_slug(requested) ==
        Metering.normalize_model_slug(active)
  end

  def effort_matches?(requested, active) when requested in [nil, "", "default"] do
    active in [nil, "", "default", "medium", "normal", "standard"]
  end

  def effort_matches?(requested, active) when is_binary(requested) and is_binary(active) do
    Metering.downcase(requested) == Metering.downcase(active)
  end

  def effort_matches?(_, _), do: false
end
