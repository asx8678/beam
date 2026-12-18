defmodule Beam.ACP.KiroPort.Configuration do
  @moduledoc false
  alias Beam.ACP.KiroPort.Cancellation
  alias Beam.ACP.Client.ActiveConfig
  alias Beam.ACP.Client.Capabilities
  alias Beam.ACP.Client.ConfigTarget
  alias Beam.ACP.Client.Mismatch
  alias Beam.ACP.Protocol

  def start_configuration(
        state,
        %Capabilities{} = caps,
        %ConfigTarget{} = target,
        from,
        timeout_ms
      ) do
    if not is_binary(target.model) or target.model == "" do
      {:error, :invalid_model_target, %{state | phase: :probed, active_config: nil}}
    else
      case resolve_target_model(target.model, caps) do
        {:error, %Mismatch{} = mismatch} ->
          {:error, {:config_mismatch, mismatch}, %{state | phase: :probed, active_config: nil}}

        {:ok, wire_model} ->
          session_id = caps.session_id || "default"

          cond do
            caps.protocol_version == :v3 and is_binary(caps.model_config_id) ->
              {rpc_id, state} = Cancellation.next_id(state)

              frame =
                Protocol.set_config_option_request(
                  rpc_id,
                  session_id,
                  caps.model_config_id,
                  wire_model
                )

              case Cancellation.send_port_frame(state, frame) do
                :ok ->
                  timer = Process.send_after(self(), {:op_timeout, rpc_id}, timeout_ms)

                  op = %{
                    kind: :config_set_model_v3,
                    rpc_id: rpc_id,
                    from: from,
                    timer: timer,
                    timeout_ms: timeout_ms,
                    target: target,
                    wire_model: wire_model
                  }

                  {:noreply, %{state | phase: :configuring, active_config: nil, pending_op: op}}

                {:error, reason} ->
                  {:error, reason, %{state | phase: :probed, active_config: nil}}
              end

            caps.protocol_version == :v2 ->
              if non_default_effort?(target.effort) do
                mismatch = %Mismatch{
                  reason: :v2_lacks_effort_control,
                  requested_model: target.model,
                  active_model: caps.active_model,
                  requested_effort: target.effort,
                  active_effort: "default",
                  available_models: caps.available_models,
                  available_efforts: [],
                  protocol_version: :v2,
                  message: "ACP v2 peer cannot set reasoning effort #{inspect(target.effort)}"
                }

                {:error, {:config_mismatch, mismatch},
                 %{state | phase: :probed, active_config: nil}}
              else
                {rpc_id, state} = Cancellation.next_id(state)
                frame = Protocol.set_model_request(rpc_id, session_id, wire_model)

                case Cancellation.send_port_frame(state, frame) do
                  :ok ->
                    timer = Process.send_after(self(), {:op_timeout, rpc_id}, timeout_ms)

                    op = %{
                      kind: :config_set_model_v2,
                      rpc_id: rpc_id,
                      from: from,
                      timer: timer,
                      timeout_ms: timeout_ms,
                      target: target,
                      wire_model: wire_model
                    }

                    {:noreply, %{state | phase: :configuring, active_config: nil, pending_op: op}}

                  {:error, reason} ->
                    {:error, reason, %{state | phase: :probed, active_config: nil}}
                end
              end

            true ->
              mismatch = %Mismatch{
                reason: :unsupported_protocol,
                requested_model: target.model,
                active_model: caps.active_model,
                requested_effort: target.effort,
                active_effort: caps.active_effort,
                available_models: caps.available_models,
                available_efforts: caps.available_efforts,
                protocol_version: caps.protocol_version,
                message: "Peer does not advertise v2 set_model or v3 configOptions"
              }

              {:error, {:config_mismatch, mismatch},
               %{state | phase: :probed, active_config: nil}}
          end
      end
    end
  end

  def continue_v3_effort_configuration(state, caps, target, wire_model, from, timeout_ms) do
    cond do
      not Protocol.model_matches?(target.model, caps.active_model) ->
        mismatch = %Mismatch{
          reason: :model_not_echoed,
          requested_model: target.model,
          active_model: caps.active_model,
          requested_effort: target.effort,
          active_effort: caps.active_effort,
          available_models: caps.available_models,
          available_efforts: caps.available_efforts,
          protocol_version: :v3,
          message:
            "Model #{target.model} not echoed after set_config_option (got #{inspect(caps.active_model)})"
        }

        {:error, {:config_mismatch, mismatch}, %{state | phase: :probed, active_config: nil}}

      not non_default_effort?(target.effort) and
          Protocol.effort_matches?(target.effort, caps.active_effort) ->
        active = %ActiveConfig{
          protocol_version: :v3,
          model: target.model,
          wire_model: caps.active_model,
          effort: caps.active_effort || "default",
          effort_config_id: caps.effort_config_id,
          config_options: caps.config_options,
          verified_at: DateTime.utc_now()
        }

        {:ok, active, %{state | phase: :ready, active_config: active}}

      not non_default_effort?(target.effort) ->
        # Active effort is non-default (e.g. "max"/"high") while caller requested "default":
        # explicitly reset back to a default-compatible effort or fail closed.
        default_wire_effort =
          if is_binary(caps.effort_config_id) do
            Enum.find(caps.available_efforts, &Protocol.effort_matches?("default", &1))
          else
            nil
          end

        if is_binary(default_wire_effort) do
          dispatch_v3_set_effort(
            state,
            caps,
            target,
            wire_model,
            default_wire_effort,
            from,
            timeout_ms
          )
        else
          mismatch = %Mismatch{
            reason: :effort_not_echoed,
            requested_model: target.model,
            active_model: caps.active_model,
            requested_effort: target.effort,
            active_effort: caps.active_effort,
            available_models: caps.available_models,
            available_efforts: caps.available_efforts,
            protocol_version: :v3,
            message:
              "Active effort #{inspect(caps.active_effort)} does not match requested default effort and cannot be reset"
          }

          {:error, {:config_mismatch, mismatch}, %{state | phase: :probed, active_config: nil}}
        end

      is_nil(caps.effort_config_id) ->
        mismatch = %Mismatch{
          reason: :effort_unsupported,
          requested_model: target.model,
          active_model: caps.active_model,
          requested_effort: target.effort,
          active_effort: caps.active_effort,
          available_models: caps.available_models,
          available_efforts: caps.available_efforts,
          protocol_version: :v3,
          message: "Peer v3 configOptions do not advertise any reasoning effort option"
        }

        {:error, {:config_mismatch, mismatch}, %{state | phase: :probed, active_config: nil}}

      not Enum.any?(caps.available_efforts, &Protocol.effort_matches?(target.effort, &1)) ->
        mismatch = %Mismatch{
          reason: :effort_not_advertised,
          requested_model: target.model,
          active_model: caps.active_model,
          requested_effort: target.effort,
          active_effort: caps.active_effort,
          available_models: caps.available_models,
          available_efforts: caps.available_efforts,
          protocol_version: :v3,
          message:
            "Requested effort #{inspect(target.effort)} not in advertised efforts #{inspect(caps.available_efforts)}"
        }

        {:error, {:config_mismatch, mismatch}, %{state | phase: :probed, active_config: nil}}

      true ->
        wire_effort =
          Enum.find(caps.available_efforts, &Protocol.effort_matches?(target.effort, &1)) ||
            target.effort

        dispatch_v3_set_effort(state, caps, target, wire_model, wire_effort, from, timeout_ms)
    end
  end

  defp dispatch_v3_set_effort(state, caps, target, wire_model, wire_effort, from, timeout_ms) do
    session_id = caps.session_id || "default"
    {rpc_id, state} = Cancellation.next_id(state)

    frame =
      Protocol.set_config_option_request(rpc_id, session_id, caps.effort_config_id, wire_effort)

    case Cancellation.send_port_frame(state, frame) do
      :ok ->
        timer = Process.send_after(self(), {:op_timeout, rpc_id}, timeout_ms)

        op = %{
          kind: :config_set_effort_v3,
          rpc_id: rpc_id,
          from: from,
          timer: timer,
          timeout_ms: timeout_ms,
          target: target,
          wire_model: wire_model
        }

        {:noreply, %{state | pending_op: op}}

      {:error, reason} ->
        {:error, reason, %{state | phase: :probed, active_config: nil}}
    end
  end

  defp resolve_target_model(requested_model, %Capabilities{available_models: available} = caps) do
    case Protocol.resolve_wire_model(requested_model, available) do
      {:ok, wire_model} ->
        {:ok, wire_model}

      :not_found ->
        {:error,
         %Mismatch{
           reason: :model_unavailable,
           requested_model: requested_model,
           active_model: caps.active_model,
           available_models: available,
           available_efforts: caps.available_efforts,
           protocol_version: caps.protocol_version,
           message:
             "Requested model #{inspect(requested_model)} is not advertised in #{inspect(available)}"
         }}
    end
  end

  defp non_default_effort?(effort) when effort in [nil, "", "default"], do: false

  defp non_default_effort?(_), do: true
end
