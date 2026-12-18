defmodule Beam.ACP.FakePeer.Capabilities do
  @moduledoc false
  alias Beam.ACP.FakePeer.Session
  alias Beam.ACP.Client.ActiveConfig
  alias Beam.ACP.Client.Capabilities
  alias Beam.ACP.Client.ConfigTarget
  alias Beam.ACP.Client.Mismatch
  alias Beam.ACP.Protocol
  @scenario_table :beam_fake_peer_scenarios

  def build_capabilities(spec, scenario) do
    proto = Map.get(scenario, :protocol_version, :v3)
    models = Map.get(scenario, :available_models, ["haiku_5_5", "opus_5_5"])

    efforts =
      if proto == :v3 do
        Map.get(scenario, :available_efforts, ["default", "low", "max"])
      else
        []
      end

    efforts_by_model = Map.get(scenario, :efforts_by_model, %{})

    effort_id =
      if proto == :v3, do: Map.get(scenario, :effort_config_id, "reasoning_effort"), else: nil

    active_model = List.first(models)
    active_effort = if proto == :v3, do: List.first(efforts) || "default", else: "default"

    config_options =
      if proto == :v3 do
        model_opt = %{
          "id" => "model",
          "category" => "model",
          "currentValue" => active_model,
          "options" => Enum.map(models, &%{"value" => &1, "name" => &1})
        }

        if effort_id && efforts != [] do
          [
            model_opt,
            %{
              "id" => effort_id,
              "category" => "reasoning_effort",
              "currentValue" => active_effort,
              "options" => Enum.map(efforts, &%{"value" => &1, "name" => &1})
            }
          ]
        else
          [model_opt]
        end
      else
        []
      end

    %Capabilities{
      protocol_version: proto,
      agent_name: "fake_kiro_peer",
      agent_version: if(proto == :v3, do: "3.0.0-fake", else: "2.0.0-fake"),
      session_id: spec.session_id || "fake_sess_#{System.unique_integer([:positive])}",
      model_config_id: if(proto == :v3, do: "model", else: nil),
      effort_config_id: effort_id,
      active_model: active_model,
      active_effort: active_effort,
      extension_methods:
        if(proto == :v3, do: ["session/set_config_option"], else: ["session/set_model"]),
      supports_set_model: proto == :v2,
      supports_config_options: proto == :v3,
      available_models: models,
      available_efforts: efforts,
      efforts_by_model: efforts_by_model,
      config_options: config_options
    }
  end

  def evaluate_config(%ConfigTarget{} = target, %Capabilities{} = caps, scenario) do
    case Protocol.resolve_wire_model(target.model || "", caps.available_models) do
      :not_found ->
        {:error,
         {:config_mismatch,
          %Mismatch{
            reason: :model_unavailable,
            requested_model: target.model,
            active_model: caps.active_model,
            requested_effort: target.effort,
            active_effort: caps.active_effort,
            available_models: caps.available_models,
            available_efforts: caps.available_efforts,
            protocol_version: caps.protocol_version,
            message: "Model #{inspect(target.model)} not advertised by FakePeer"
          }}}

      {:ok, wire_model} ->
        non_default_effort = target.effort not in [nil, "", "default"]

        model_efforts =
          Map.get(caps.efforts_by_model, wire_model) ||
            Map.get(caps.efforts_by_model, target.model) ||
            caps.available_efforts

        cond do
          caps.protocol_version == :v2 and non_default_effort ->
            {:error,
             {:config_mismatch,
              %Mismatch{
                reason: :v2_lacks_effort_control,
                requested_model: target.model,
                active_model: wire_model,
                requested_effort: target.effort,
                active_effort: "default",
                available_models: caps.available_models,
                available_efforts: [],
                protocol_version: :v2,
                message: "ACP v2 FakePeer does not support effort #{inspect(target.effort)}"
              }}}

          non_default_effort and is_nil(caps.effort_config_id) ->
            {:error,
             {:config_mismatch,
              %Mismatch{
                reason: :effort_unsupported,
                requested_model: target.model,
                active_model: wire_model,
                requested_effort: target.effort,
                active_effort: caps.active_effort,
                available_models: caps.available_models,
                available_efforts: model_efforts,
                protocol_version: caps.protocol_version,
                message: "FakePeer does not advertise an effort config option"
              }}}

          non_default_effort and
              not Enum.any?(model_efforts, &Protocol.effort_matches?(target.effort, &1)) ->
            {:error,
             {:config_mismatch,
              %Mismatch{
                reason: :effort_not_advertised,
                requested_model: target.model,
                active_model: wire_model,
                requested_effort: target.effort,
                active_effort: caps.active_effort,
                available_models: caps.available_models,
                available_efforts: model_efforts,
                protocol_version: caps.protocol_version,
                message:
                  "Requested effort #{inspect(target.effort)} unavailable (advertised: #{inspect(model_efforts)})"
              }}}

          true ->
            echoed_effort =
              Map.get(scenario, :echo_effort_override) ||
                if(non_default_effort, do: target.effort, else: "default")

            echoed_model = Map.get(scenario, :echo_model_override) || wire_model

            cond do
              not Protocol.model_matches?(target.model, echoed_model) ->
                {:error,
                 {:config_mismatch,
                  %Mismatch{
                    reason: :model_not_echoed,
                    requested_model: target.model,
                    active_model: echoed_model,
                    requested_effort: target.effort,
                    active_effort: echoed_effort,
                    available_models: caps.available_models,
                    available_efforts: model_efforts,
                    protocol_version: caps.protocol_version,
                    message:
                      "FakePeer echoed model #{inspect(echoed_model)} instead of #{inspect(target.model)}"
                  }}}

              not Protocol.effort_matches?(target.effort, echoed_effort) ->
                {:error,
                 {:config_mismatch,
                  %Mismatch{
                    reason: :effort_not_echoed,
                    requested_model: target.model,
                    active_model: echoed_model,
                    requested_effort: target.effort,
                    active_effort: echoed_effort,
                    available_models: caps.available_models,
                    available_efforts: model_efforts,
                    protocol_version: caps.protocol_version,
                    message:
                      "FakePeer echoed effort #{inspect(echoed_effort)} instead of #{inspect(target.effort)}"
                  }}}

              true ->
                {:ok,
                 %ActiveConfig{
                   protocol_version: caps.protocol_version,
                   model: target.model,
                   wire_model: echoed_model,
                   effort: echoed_effort,
                   effort_config_id: caps.effort_config_id,
                   config_options: caps.config_options,
                   verified_at: DateTime.utc_now()
                 }}
            end
        end
    end
  end

  def resolve_scenario(spec, opts, caller_pid) do
    cond do
      is_map(Keyword.get(opts, :scenario)) ->
        Keyword.get(opts, :scenario)

      is_map(Map.get(spec.metadata || %{}, :scenario)) ->
        Map.get(spec.metadata, :scenario)

      key = Keyword.get(opts, :scenario_key) || Map.get(spec.metadata || %{}, :scenario_key) ->
        Session.get_scenario(key) || %{}

      spec.attempt_id && Session.get_scenario(spec.attempt_id) ->
        Session.get_scenario(spec.attempt_id)

      spec.task_id && Session.get_scenario(spec.task_id) ->
        Session.get_scenario(spec.task_id)

      spec.run_id && Session.get_scenario(spec.run_id) ->
        Session.get_scenario(spec.run_id)

      is_pid(caller_pid) && Session.get_scenario(caller_pid) ->
        Session.get_scenario(caller_pid)

      true ->
        %{}
    end
  end

  def ensure_scenario_table do
    case :ets.whereis(@scenario_table) do
      :undefined ->
        try do
          :ets.new(@scenario_table, [:named_table, :public, :set, read_concurrency: true])
        rescue
          ArgumentError -> @scenario_table
        end

      tid ->
        tid
    end
  end

  def record(state, entry) do
    %{state | history: [entry | state.history]}
  end

  def outcome_tag({:ok, _}), do: :ok

  def outcome_tag({:error, reason}), do: {:error, reason}

  def outcome_tag(other), do: other

  def cancel_timer(ref) when is_reference(ref) do
    Process.cancel_timer(ref)
    :ok
  end

  def cancel_timer(_), do: :ok

  def notify_throttle(cb, retry_after_ms) when is_function(cb, 1) do
    try do
      cb.({:throttled, retry_after_ms})
    rescue
      _ -> :ok
    end
  end

  def notify_throttle(_, _), do: :ok

  def call_safe(pid, message, timeout) do
    GenServer.call(pid, message, timeout)
  catch
    :exit, {:noproc, _} -> {:error, :session_closed}
    :exit, {:normal, _} -> {:error, :session_closed}
    :exit, {:shutdown, _} -> {:error, :session_closed}
    :exit, {:timeout, _} -> {:error, :call_timeout}
  end

  def stringify_keys(map) when is_map(map) do
    Map.new(map, fn
      {k, v} when is_atom(k) -> {Atom.to_string(k), stringify_keys(v)}
      {k, v} -> {k, stringify_keys(v)}
    end)
  end

  def stringify_keys(list) when is_list(list), do: Enum.map(list, &stringify_keys/1)

  def stringify_keys(other), do: other
end
