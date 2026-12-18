defmodule Beam.ACP.Protocol do
  @moduledoc """
  Pure NDJSON JSON-RPC 2.0 protocol codec, frame accumulator, CLI v2/v3
  capability & config-option normalizer, request-ID classifier, and usage/credit
  metadata extractor for Kiro ACP.
  """
  alias Beam.ACP.Client.Capabilities
  alias Beam.ACP.Client.ConfigTarget
  alias Beam.ACP.Protocol.Buffer
  alias Beam.ACP.UsageReport

  @spec default_max_line_bytes() :: pos_integer()
  defdelegate default_max_line_bytes(), to: Beam.ACP.Protocol.Framing

  @spec new_buffer(keyword()) :: Buffer.t()
  defdelegate new_buffer(opts \\ []), to: Beam.ACP.Protocol.Framing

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
  defdelegate feed(buffer, chunk), to: Beam.ACP.Protocol.Framing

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
  defdelegate classify_message(map), to: Beam.ACP.Protocol.Framing

  @spec encode_request(integer() | String.t(), String.t(), map()) :: binary()
  defdelegate encode_request(id, method, params \\ %{}), to: Beam.ACP.Protocol.Framing

  @spec encode_notification(String.t(), map()) :: binary()
  defdelegate encode_notification(method, params \\ %{}), to: Beam.ACP.Protocol.Framing

  @spec encode_response(integer() | String.t(), term()) :: binary()
  defdelegate encode_response(id, result), to: Beam.ACP.Protocol.Framing

  @spec encode_error(integer() | String.t(), integer(), String.t(), term()) :: binary()
  defdelegate encode_error(id, code, message, data \\ nil), to: Beam.ACP.Protocol.Framing

  @doc """
  Builds an ACP `initialize` JSON-RPC request granting zero file-write and zero
  terminal/shell client capabilities unless `allow_workspace_write: true`.
  """
  @spec initialize_request(integer() | String.t(), keyword()) :: binary()
  defdelegate initialize_request(id, opts \\ []), to: Beam.ACP.Protocol.Framing

  @spec session_new_request(integer() | String.t(), String.t(), keyword()) :: binary()
  defdelegate session_new_request(id, cwd, opts \\ []), to: Beam.ACP.Protocol.Framing

  @doc """
  Builds a CLI v2 `session/set_model` request.
  """
  @spec set_model_request(integer() | String.t(), String.t(), String.t()) :: binary()
  defdelegate set_model_request(id, session_id, model_id), to: Beam.ACP.Protocol.Framing

  @doc """
  Builds a CLI v3 `session/set_config_option` request.
  """
  @spec set_config_option_request(integer() | String.t(), String.t(), String.t(), String.t()) ::
          binary()
  defdelegate set_config_option_request(id, session_id, config_id, value),
    to: Beam.ACP.Protocol.Framing

  @doc """
  Builds an ACP `session/prompt` request.
  """
  @spec session_prompt_request(integer() | String.t(), String.t(), String.t(), keyword()) ::
          binary()
  defdelegate session_prompt_request(id, session_id, prompt_text, opts \\ []),
    to: Beam.ACP.Protocol.Framing

  @doc """
  Builds an ACP `session/cancel` notification.
  """
  @spec session_cancel_notification(String.t(), String.t() | nil) :: binary()
  defdelegate session_cancel_notification(session_id, turn_id \\ nil),
    to: Beam.ACP.Protocol.Framing

  @doc """
  Parses `initialize` and `session/new` results into a normalized `%Capabilities{}`
  supporting both CLI v2 (`session/set_model`) and CLI v3 (`configOptions` +
  `session/set_config_option`).
  """
  @spec parse_capabilities(map(), map()) :: Capabilities.t()
  defdelegate parse_capabilities(init_result, session_new_result \\ %{}),
    to: Beam.ACP.Protocol.Framing

  @doc """
  Strictly refreshes `%Capabilities{}` from a v3 `session/set_config_option`
  response map. Fails closed with `{:error, :missing_config_options}` when the
  peer omits `"configOptions"` so stale active model/effort values can never be
  treated as freshly verified.
  """
  @spec refresh_capabilities_from_config_options(Capabilities.t(), term()) ::
          {:ok, Capabilities.t()} | {:error, :missing_config_options}
  defdelegate refresh_capabilities_from_config_options(caps, result),
    to: Beam.ACP.Protocol.Framing

  @doc """
  Refreshes `%Capabilities{}` from a v3 `configOptions` list (or response map
  containing `"configOptions"`), re-discovering `model_config_id`,
  `effort_config_id`, `available_models`, `available_efforts`, and active values.
  """
  @spec update_capabilities_from_config_options(Capabilities.t(), [map()] | map()) ::
          Capabilities.t()
  defdelegate update_capabilities_from_config_options(caps, result), to: Beam.ACP.Protocol.Framing

  @doc """
  Finds the model selector option inside v3 `configOptions`.
  """
  @spec find_model_config_option([map()]) :: map() | nil
  defdelegate find_model_config_option(config_options), to: Beam.ACP.Protocol.Framing

  @doc """
  Dynamically discovers the reasoning-effort option inside v3 `configOptions`
  without hardcoding a single wire `configId`.
  """
  @spec find_effort_config_option([map()]) :: map() | nil
  defdelegate find_effort_config_option(config_options), to: Beam.ACP.Protocol.Framing

  @doc """
  Normalizes shorthand targets such as `"haiku_max"` into canonical
  `%ConfigTarget{model: "haiku_5_5", effort: "max"}`.
  """
  @spec normalize_target(ConfigTarget.t()) :: ConfigTarget.t()
  defdelegate normalize_target(target), to: Beam.ACP.Protocol.Framing

  @doc """
  Resolves a requested canonical model (e.g. `"haiku_5_5"`, `"opus_5_5"`) or
  wire slug against the peer's advertised `available_models`.
  """
  @spec resolve_wire_model(String.t(), [String.t()]) :: {:ok, String.t()} | :not_found
  defdelegate resolve_wire_model(requested, available_models), to: Beam.ACP.Protocol.Framing

  @doc """
  Returns true when `active_model` matches `requested_model` directly or via
  known canonical alias equivalence.
  """
  @spec model_matches?(String.t() | nil, String.t() | nil) :: boolean()
  defdelegate model_matches?(requested, active), to: Beam.ACP.Protocol.Framing

  @doc """
  Returns true when `active_effort` matches `requested_effort`.
  """
  @spec effort_matches?(String.t() | nil, String.t() | nil) :: boolean()
  defdelegate effort_matches?(requested, active), to: Beam.ACP.Protocol.Framing

  @doc """
  Extracts `%UsageReport{}` from a v2 `_kiro.dev/metadata` notification payload
  or a v3 `session/prompt` result map.
  """
  @spec extract_usage(map(), keyword()) :: UsageReport.t() | nil
  defdelegate extract_usage(payload, opts \\ []), to: Beam.ACP.Protocol.Metering

  @doc """
  Extracts text deltas from ACP streaming notifications (`session/update`).
  """
  @spec extract_notification_text(String.t(), map()) :: String.t() | nil
  defdelegate extract_notification_text(method, params), to: Beam.ACP.Protocol.Metering

  @doc """
  Extracts final response text from a `session/prompt` result map, falling back
  to accumulated streamed chunks.
  """
  @spec extract_prompt_result_text(map(), [String.t()]) :: String.t()
  defdelegate extract_prompt_result_text(result, streamed_texts \\ []),
    to: Beam.ACP.Protocol.Metering

  @doc """
  Attempts to decode a JSON object from response text (including fenced `json`
  code blocks). Returns `nil` when plain text is returned.
  """
  @spec maybe_decode_structured(String.t()) :: map() | nil
  defdelegate maybe_decode_structured(text), to: Beam.ACP.Protocol.Metering

  @doc """
  Detects rate-limit / HTTP 429 throttling in a JSON-RPC error object.
  """
  @spec rate_limited_error?(map()) :: {:throttled, non_neg_integer()} | :not_throttled
  defdelegate rate_limited_error?(error), to: Beam.ACP.Protocol.Metering
end
