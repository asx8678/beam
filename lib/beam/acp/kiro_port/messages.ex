defmodule Beam.ACP.KiroPort.Messages do
  @moduledoc false
  alias Beam.ACP.KiroPort.Cancellation
  alias Beam.ACP.KiroPort.Launcher
  alias Beam.ACP.KiroPort.ProcessCleanup
  alias Beam.ACP.Client.ActiveConfig
  alias Beam.ACP.Client.Mismatch
  alias Beam.ACP.Client.PromptResult
  alias Beam.ACP.Protocol
  alias Beam.Redactor

  def handle_message({:request, id, method, _params}, state) do
    if state.spec.allow_workspace_write == false do
      err =
        Protocol.encode_error(id, -32601, "Method #{method} not permitted in read-only session")

      _ = Cancellation.send_port_frame(state, err)
    else
      err = Protocol.encode_error(id, -32601, "Client method #{method} not implemented")
      _ = Cancellation.send_port_frame(state, err)
    end

    {:noreply, state}
  end

  # Handle streaming & metadata notifications

  def handle_message({:notification, "_kiro.dev/metadata", params}, state) do
    usage =
      Protocol.extract_usage(params,
        model: state.active_config && state.active_config.model,
        effort: state.active_config && state.active_config.effort
      )

    state =
      case state.pending_prompt do
        %{} = pending when not is_nil(usage) ->
          pending = Cancellation.reset_idle_timer(pending)
          %{state | pending_prompt: %{pending | usage: usage}}

        %{} = pending ->
          %{state | pending_prompt: Cancellation.reset_idle_timer(pending)}

        nil ->
          state
      end

    {:noreply, state}
  end

  def handle_message({:notification, method, params}, %{pending_prompt: %{} = pending} = state) do
    chunk_text = Protocol.extract_notification_text(method, params)
    text_bytes = if is_binary(chunk_text), do: byte_size(chunk_text), else: 0
    chunk_bytes = max(text_bytes, :erlang.external_size(params))
    new_stream_bytes = pending.stream_bytes + chunk_bytes

    if new_stream_bytes > pending.max_stream_bytes do
      Cancellation.cancel_prompt_timers(pending)
      state = ProcessCleanup.kill_and_cleanup(%{state | pending_prompt: nil})

      GenServer.reply(
        pending.from,
        {:error, {:stream_limit_exceeded, new_stream_bytes, pending.max_stream_bytes}}
      )

      state = Cancellation.reply_cancel_waiters(state, :ok)
      {:stop, :normal, %{state | phase: :closing}}
    else
      pending = Cancellation.reset_idle_timer(pending)

      if is_function(pending.stream_callback, 1) do
        try do
          pending.stream_callback.(%{
            "method" => method,
            "params" => params,
            "text" => chunk_text
          })
        rescue
          _ -> :ok
        end
      end

      pending = %{
        pending
        | chunks: [%{"method" => method, "params" => params} | pending.chunks],
          texts: if(is_binary(chunk_text), do: [chunk_text | pending.texts], else: pending.texts),
          stream_bytes: new_stream_bytes
      }

      {:noreply, %{state | pending_prompt: pending}}
    end
  end

  def handle_message({:notification, _method, _params}, state) do
    {:noreply, state}
  end

  # Probe step 1: initialize response -> send session/new

  def handle_message(
        {:response, rpc_id, init_result},
        %{pending_op: %{kind: :probe_init, rpc_id: rpc_id} = op} = state
      ) do
    {next_rpc_id, state} = Cancellation.next_id(state)
    frame = Protocol.session_new_request(next_rpc_id, state.cwd)

    case Cancellation.send_port_frame(state, frame) do
      :ok ->
        Cancellation.cancel_timer(op.timer)
        timer = Process.send_after(self(), {:op_timeout, next_rpc_id}, op.timeout_ms)

        next_op = %{
          kind: :probe_session_new,
          rpc_id: next_rpc_id,
          from: op.from,
          timer: timer,
          init_result: if(is_map(init_result), do: init_result, else: %{})
        }

        {:noreply, %{state | pending_op: next_op}}

      {:error, reason} ->
        Cancellation.cancel_timer(op.timer)
        GenServer.reply(op.from, {:error, reason})
        {:noreply, %{state | pending_op: nil}}
    end
  end

  # Probe step 2: session/new response -> parse capabilities -> :probed

  def handle_message(
        {:response, rpc_id, session_result},
        %{pending_op: %{kind: :probe_session_new, rpc_id: rpc_id} = op} = state
      ) do
    Cancellation.cancel_timer(op.timer)

    caps =
      Protocol.parse_capabilities(
        op.init_result,
        if(is_map(session_result), do: session_result, else: %{})
      )

    GenServer.reply(op.from, {:ok, caps})
    {:noreply, %{state | capabilities: caps, phase: :probed, pending_op: nil}}
  end

  # Configure v3 step 1: model set response -> require fresh configOptions -> verify & set effort

  def handle_message(
        {:response, rpc_id, result},
        %{pending_op: %{kind: :config_set_model_v3, rpc_id: rpc_id} = op} = state
      ) do
    Cancellation.cancel_timer(op.timer)

    case Protocol.refresh_capabilities_from_config_options(state.capabilities, result) do
      {:error, :missing_config_options} ->
        mismatch = %Mismatch{
          reason: :missing_config_options,
          requested_model: op.target.model,
          active_model: nil,
          requested_effort: op.target.effort,
          active_effort: nil,
          available_models: state.capabilities.available_models,
          available_efforts: state.capabilities.available_efforts,
          protocol_version: :v3,
          message: "Peer omitted fresh configOptions in v3 set_config_option response"
        }

        GenServer.reply(op.from, {:error, {:config_mismatch, mismatch}})
        {:noreply, %{state | pending_op: nil, phase: :probed, active_config: nil}}

      {:ok, caps} ->
        state = %{state | capabilities: caps, pending_op: nil}

        case Beam.ACP.KiroPort.Configuration.continue_v3_effort_configuration(
               state,
               caps,
               op.target,
               op.wire_model,
               op.from,
               op.timeout_ms
             ) do
          {:noreply, new_state} ->
            {:noreply, new_state}

          {:ok, active_config, new_state} ->
            GenServer.reply(op.from, {:ok, active_config})
            {:noreply, new_state}

          {:error, reason, new_state} ->
            GenServer.reply(op.from, {:error, reason})
            {:noreply, %{new_state | phase: :probed, active_config: nil}}
        end
    end
  end

  # Configure v3 step 2: effort set response -> require fresh configOptions & confirm echoed model + effort -> :ready

  def handle_message(
        {:response, rpc_id, result},
        %{pending_op: %{kind: :config_set_effort_v3, rpc_id: rpc_id} = op} = state
      ) do
    Cancellation.cancel_timer(op.timer)

    case Protocol.refresh_capabilities_from_config_options(state.capabilities, result) do
      {:error, :missing_config_options} ->
        mismatch = %Mismatch{
          reason: :missing_config_options,
          requested_model: op.target.model,
          active_model: nil,
          requested_effort: op.target.effort,
          active_effort: nil,
          available_models: state.capabilities.available_models,
          available_efforts: state.capabilities.available_efforts,
          protocol_version: :v3,
          message: "Peer omitted fresh configOptions in v3 effort set_config_option response"
        }

        GenServer.reply(op.from, {:error, {:config_mismatch, mismatch}})
        {:noreply, %{state | pending_op: nil, phase: :probed, active_config: nil}}

      {:ok, caps} ->
        state = %{state | capabilities: caps, pending_op: nil}

        cond do
          not Protocol.model_matches?(op.target.model, caps.active_model) ->
            mismatch = %Mismatch{
              reason: :model_not_echoed,
              requested_model: op.target.model,
              active_model: caps.active_model,
              requested_effort: op.target.effort,
              active_effort: caps.active_effort,
              available_models: caps.available_models,
              available_efforts: caps.available_efforts,
              protocol_version: :v3,
              message:
                "Requested model #{op.target.model} was not echoed as active (got #{inspect(caps.active_model)})"
            }

            GenServer.reply(op.from, {:error, {:config_mismatch, mismatch}})
            {:noreply, %{state | phase: :probed, active_config: nil}}

          not Protocol.effort_matches?(op.target.effort, caps.active_effort) ->
            mismatch = %Mismatch{
              reason: :effort_not_echoed,
              requested_model: op.target.model,
              active_model: caps.active_model,
              requested_effort: op.target.effort,
              active_effort: caps.active_effort,
              available_models: caps.available_models,
              available_efforts: caps.available_efforts,
              protocol_version: :v3,
              message:
                "Requested effort #{op.target.effort} was not echoed as active (got #{inspect(caps.active_effort)})"
            }

            GenServer.reply(op.from, {:error, {:config_mismatch, mismatch}})
            {:noreply, %{state | phase: :probed, active_config: nil}}

          true ->
            active = %ActiveConfig{
              protocol_version: :v3,
              model: op.target.model,
              wire_model: caps.active_model,
              effort: caps.active_effort || op.target.effort,
              effort_config_id: caps.effort_config_id,
              config_options: caps.config_options,
              verified_at: DateTime.utc_now()
            }

            GenServer.reply(op.from, {:ok, active})
            {:noreply, %{state | phase: :ready, active_config: active}}
        end
    end
  end

  # Configure v2: set_model response (must explicitly echo active model; never fall back to op.wire_model)

  def handle_message(
        {:response, rpc_id, result},
        %{pending_op: %{kind: :config_set_model_v2, rpc_id: rpc_id} = op} = state
      ) do
    Cancellation.cancel_timer(op.timer)

    echoed_model =
      if is_map(result) do
        Map.get(result, "modelId") ||
          Map.get(result, "currentModelId") ||
          Map.get(result, "activeModel") ||
          Map.get(result, "model_id")
      else
        nil
      end

    if is_binary(echoed_model) and Protocol.model_matches?(op.target.model, echoed_model) do
      caps = %{state.capabilities | active_model: echoed_model}

      active = %ActiveConfig{
        protocol_version: :v2,
        model: op.target.model,
        wire_model: echoed_model,
        effort: "default",
        effort_config_id: nil,
        config_options: [],
        verified_at: DateTime.utc_now()
      }

      GenServer.reply(op.from, {:ok, active})

      {:noreply,
       %{state | capabilities: caps, active_config: active, phase: :ready, pending_op: nil}}
    else
      mismatch = %Mismatch{
        reason: :model_not_echoed,
        requested_model: op.target.model,
        active_model: echoed_model,
        requested_effort: op.target.effort,
        active_effort: "default",
        available_models: state.capabilities.available_models,
        available_efforts: [],
        protocol_version: :v2,
        message: "Requested v2 model #{op.target.model} not echoed (got #{inspect(echoed_model)})"
      }

      GenServer.reply(op.from, {:error, {:config_mismatch, mismatch}})
      {:noreply, %{state | phase: :probed, active_config: nil, pending_op: nil}}
    end
  end

  # Error response for pending probe/configure op

  def handle_message(
        {:error_response, rpc_id, error_map},
        %{pending_op: %{rpc_id: rpc_id} = op} = state
      ) do
    Cancellation.cancel_timer(op.timer)
    redacted_err = Redactor.redact(error_map)
    next_phase = if state.capabilities, do: :probed, else: :booting
    GenServer.reply(op.from, {:error, {:rpc_error, redacted_err}})
    {:noreply, %{state | pending_op: nil, phase: next_phase, active_config: nil}}
  end

  # Prompt turn success response

  def handle_message(
        {:response, rpc_id, result},
        %{pending_prompt: %{rpc_id: rpc_id} = pending} = state
      ) do
    Cancellation.cancel_prompt_timers(pending)
    Cancellation.cancel_timer(state.cancel_grace_timer)

    result_map = if is_map(result), do: result, else: %{}

    stop_reason =
      Map.get(result_map, "stopReason") || Map.get(result_map, "stop_reason") || "end_turn"

    if pending.cancelling or stop_reason in ["cancelled", "canceled"] do
      state = %{state | cancel_grace_timer: nil}
      state = Cancellation.finish_cancelled_turn(state)
      {:noreply, %{state | phase: :ready}}
    else
      streamed = Enum.reverse(pending.texts)
      text = Protocol.extract_prompt_result_text(result_map, streamed)
      structured = Protocol.maybe_decode_structured(text)

      usage =
        Protocol.extract_usage(result_map,
          model: state.active_config && state.active_config.model,
          effort: state.active_config && state.active_config.effort
        ) || pending.usage

      stderr_info =
        ProcessCleanup.read_redacted_stderr(
          state.stderr_file,
          state.spec.max_stderr_bytes
        )

      duration_ms = max(System.monotonic_time(:millisecond) - pending.started_mono, 0)

      prompt_result = %PromptResult{
        turn_id: pending.turn_id,
        session_id: state.capabilities && state.capabilities.session_id,
        stop_reason: stop_reason,
        text: text,
        structured: structured,
        chunks: Enum.reverse(pending.chunks),
        usage: usage,
        active_config: state.active_config,
        duration_ms: duration_ms,
        stderr_excerpt: if(stderr_info.content == "", do: nil, else: stderr_info.content)
      }

      GenServer.reply(pending.from, {:ok, prompt_result})

      state =
        Cancellation.reply_cancel_waiters(
          %{state | pending_prompt: nil, cancel_grace_timer: nil, phase: :ready},
          :ok
        )

      {:noreply, state}
    end
  end

  # Prompt turn JSON-RPC error response (including 429 throttle detection)

  def handle_message(
        {:error_response, rpc_id, error_map},
        %{pending_prompt: %{rpc_id: rpc_id} = pending} = state
      ) do
    Cancellation.cancel_prompt_timers(pending)
    Cancellation.cancel_timer(state.cancel_grace_timer)
    redacted_err = Redactor.redact(error_map)

    if pending.cancelling do
      state =
        Cancellation.finish_cancelled_turn(%{state | cancel_grace_timer: nil})

      {:noreply, %{state | phase: :ready}}
    else
      reply =
        case Protocol.rate_limited_error?(error_map) do
          {:throttled, retry_after_ms} ->
            Launcher.notify_throttle(state.on_throttle, retry_after_ms)
            {:error, {:throttled, retry_after_ms, redacted_err}}

          :not_throttled ->
            {:error, {:rpc_error, redacted_err}}
        end

      GenServer.reply(pending.from, reply)

      state =
        Cancellation.reply_cancel_waiters(
          %{state | pending_prompt: nil, cancel_grace_timer: nil, phase: :ready},
          :ok
        )

      {:noreply, state}
    end
  end

  def handle_message(_other, state) do
    {:noreply, state}
  end
end
