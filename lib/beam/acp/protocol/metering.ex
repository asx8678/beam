defmodule Beam.ACP.Protocol.Metering do
  @moduledoc false

  alias Beam.ACP.Client.Capabilities
  alias Beam.ACP.UsageReport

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
          if(
            Map.get(usage_map, "meteringDelayed") == true or
              Map.get(usage_map, "metering_delayed") == true,
            do: "pending",
            else: nil
          )

      metering_status =
        cond do
          raw_status in ["pending", "delayed", "delayed_pending"] -> :pending
          raw_status in ["reported", "final", "reported_final"] -> :reported
          is_integer(reported_micros) -> :reported
          true -> :unavailable
        end

      %UsageReport{
        model:
          get_string(usage_map, ["model", "modelId", "model_id"]) || Keyword.get(opts, :model),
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

  def extract_extension_methods(map) when is_map(map) do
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

  def extract_config_options(map) when is_map(map) do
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

  def apply_v2_models(%Capabilities{} = caps, nil), do: caps

  def apply_v2_models(%Capabilities{} = caps, models_map) when is_map(models_map) do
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

  def apply_v2_models(%Capabilities{} = caps, models_list) when is_list(models_list) do
    apply_v2_models(caps, %{"availableModels" => models_list})
  end

  def apply_v2_models(caps, _), do: caps

  def extract_option_id(opt) when is_map(opt) do
    Map.get(opt, "id") || Map.get(opt, "configId") || Map.get(opt, "config_id")
  end

  def extract_current_value(opt) when is_map(opt) do
    val =
      Map.get(opt, "currentValue") ||
        Map.get(opt, "current_value") ||
        Map.get(opt, "value")

    if is_binary(val), do: val, else: nil
  end

  def extract_option_values(opt) when is_map(opt) do
    raw = Map.get(opt, "options") || Map.get(opt, "values") || []

    Enum.flat_map(raw, fn
      %{"value" => v} when is_binary(v) -> [v]
      %{"id" => v} when is_binary(v) -> [v]
      v when is_binary(v) -> [v]
      _ -> []
    end)
  end

  def canonical_aliases_for(requested) do
    norm = downcase(requested)

    case Enum.find(@model_aliases, fn {canonical, list} ->
           canonical == norm or norm in list
         end) do
      {_canonical, list} -> list
      nil -> [norm]
    end
  end

  def normalize_model_slug(slug) when is_binary(slug) do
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

  def maybe_put(map, _key, nil), do: map

  def maybe_put(map, key, val), do: Map.put(map, key, val)

  def non_empty_map(map) when is_map(map) and map_size(map) > 0, do: map

  def non_empty_map(_), do: nil

  def downcase(s) when is_binary(s), do: String.downcase(s)

  def downcase(_), do: ""
end
