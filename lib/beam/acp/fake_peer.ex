defmodule Beam.ACP.FakePeer do
  @moduledoc """
  Deterministic programmable `GenServer` implementing `Beam.ACP.Client` for
  fast, isolated (`async: true`) testing without requiring `kiro-cli`.

  Supports:
  - Scripted responses/proposals (list queue, callback function, or static value)
  - CLI v2 and v3 capability simulation
  - Missing reasoning efforts (`"max"`, `"low"`) & wrong-echo mismatch testing
  - HTTP 429 throttling (`{:throttled, retry_after_ms}`)
  - Stalls & hard timeouts (`{:stall, ms}`, `{:timeout, ms}`)
  - Transport crash/drop simulation (`:crash`, `{:crash, reason}`, `{:exit, reason}`)
  - Delayed metering (`metering_status: :pending`)
  - Full call history & `prompt_dispatch_count/1` inspection
  - Per-test isolation via `spec.metadata[:scenario]`, `opts[:scenario]`, or
    ETS-backed `register_scenario/2` keyed by test PID / scenario key.
  """

  use GenServer

  @behaviour Beam.ACP.Client

  alias Beam.ACP.Client.{
    ActiveConfig,
    Capabilities,
    ConfigTarget,
    Mismatch,
    PromptRequest,
    PromptResult,
    SessionSpec
  }

  alias Beam.ACP.{Protocol, UsageReport}
  alias Beam.ACP.Supervisor, as: ACPSupervisor

  @scenario_table :beam_fake_peer_scenarios

  defstruct [
    :spec,
    :scenario,
    :capabilities,
    :active_config,
    :pending_prompt,
    :on_throttle,
    phase: :booting,
    responses_queue: [],
    history: [],
    prompt_dispatch_count: 0,
    turn_counter: 0
  ]

  # ---------------------------------------------------------------------------
  # Per-Test Scenario Registry (ETS, async: true safe)
  # ---------------------------------------------------------------------------

  @doc """
  Registers a scenario map under `key` (e.g. `self()`, `run_id`, `task_id`, or
  a custom atom/string key) so parallel tests remain completely isolated.
  """
  @spec register_scenario(term(), map()) :: :ok
  def register_scenario(key \\ self(), scenario) when is_map(scenario) do
    ensure_scenario_table()
    :ets.insert(@scenario_table, {key, scenario})
    :ok
  end

  @doc """
  Removes a previously registered scenario key.
  """
  @spec clear_scenario(term()) :: :ok
  def clear_scenario(key \\ self()) do
    if :ets.whereis(@scenario_table) != :undefined do
      :ets.delete(@scenario_table, key)
    end

    :ok
  end

  @doc """
  Looks up a scenario by key.
  """
  @spec get_scenario(term()) :: map() | nil
  def get_scenario(key) do
    if :ets.whereis(@scenario_table) != :undefined do
      case :ets.lookup(@scenario_table, key) do
        [{^key, scenario}] -> scenario
        _ -> nil
      end
    else
      nil
    end
  end

  # ---------------------------------------------------------------------------
  # Public API & Behaviour Callbacks
  # ---------------------------------------------------------------------------

  @spec start_link(SessionSpec.t(), keyword()) :: GenServer.on_start()
  def start_link(%SessionSpec{} = spec, opts \\ []) do
    caller_pid = Keyword.get(opts, :caller_pid, self())
    GenServer.start_link(__MODULE__, {spec, opts, caller_pid})
  end

  @impl Beam.ACP.Client
  def start_session(%SessionSpec{} = spec, opts \\ []) do
    opts = Keyword.put_new(opts, :caller_pid, self())
    timeout_ms = Keyword.get(opts, :initialize_timeout_ms, spec.initialize_timeout_ms)

    start_result =
      case Keyword.get(opts, :supervisor) do
        sup when not is_nil(sup) ->
          ACPSupervisor.start_child(sup, __MODULE__, spec, opts)

        nil ->
          if Keyword.get(opts, :use_default_supervisor, true) and
               Process.whereis(ACPSupervisor) != nil do
            ACPSupervisor.start_child(ACPSupervisor, __MODULE__, spec, opts)
          else
            start_link(spec, opts)
          end
      end

    case start_result do
      {:ok, pid} ->
        case probe_capabilities(pid, timeout_ms) do
          {:ok, %Capabilities{} = caps} ->
            {:ok, pid, caps}

          {:error, reason} ->
            stop_session(pid, :probe_failed)
            {:error, reason}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  @impl Beam.ACP.Client
  def probe_capabilities(pid, timeout_ms \\ 15_000) when is_pid(pid) do
    call_safe(pid, :probe_capabilities, timeout_ms)
  end

  @impl Beam.ACP.Client
  def configure_session(pid, %ConfigTarget{} = target, timeout_ms \\ 10_000) when is_pid(pid) do
    call_safe(pid, {:configure_session, target}, timeout_ms)
  end

  @impl Beam.ACP.Client
  def send_prompt(pid, %PromptRequest{} = request, opts \\ []) when is_pid(pid) do
    call_safe(pid, {:send_prompt, request, opts}, :infinity)
  end

  @impl Beam.ACP.Client
  def cancel_turn(pid, turn_id, opts \\ []) when is_pid(pid) and is_binary(turn_id) do
    case call_safe(pid, {:cancel_turn, turn_id, opts}, 10_000) do
      {:error, :session_closed} -> :ok
      other -> other
    end
  end

  @impl Beam.ACP.Client
  def stop_session(pid, reason \\ :normal) when is_pid(pid) do
    if Process.alive?(pid) do
      try do
        GenServer.call(pid, {:stop_session, reason}, 5_000)
      catch
        :exit, _ -> :ok
      end
    else
      :ok
    end
  end

  # ---------------------------------------------------------------------------
  # Inspection Helpers for Deterministic Assertions
  # ---------------------------------------------------------------------------

  @doc """
  Returns the chronological list of operations recorded on this FakePeer session.
  """
  @spec history(pid()) :: [tuple()]
  def history(pid) when is_pid(pid) do
    GenServer.call(pid, :history, 5_000)
  end

  @doc """
  Returns the number of `session/prompt` calls actually dispatched to this peer.
  Useful for asserting `prompt_dispatch_count == 0` on pre-dispatch mismatches.
  """
  @spec prompt_dispatch_count(pid()) :: non_neg_integer()
  def prompt_dispatch_count(pid) when is_pid(pid) do
    GenServer.call(pid, :prompt_dispatch_count, 5_000)
  end

  @doc """
  Returns the current lifecycle phase of the FakePeer session.
  """
  @spec state_name(pid()) :: atom()
  def state_name(pid) when is_pid(pid) do
    GenServer.call(pid, :state_name, 5_000)
  end

  @doc """
  Enqueues an additional scripted response onto a running FakePeer session.
  """
  @spec enqueue_response(pid(), term()) :: :ok
  def enqueue_response(pid, response) when is_pid(pid) do
    GenServer.call(pid, {:enqueue_response, response}, 5_000)
  end

  # ---------------------------------------------------------------------------
  # GenServer Callbacks
  # ---------------------------------------------------------------------------

  @impl true
  def init({%SessionSpec{} = spec, opts, caller_pid}) do
    scenario = resolve_scenario(spec, opts, caller_pid)

    responses_queue =
      case Map.get(scenario, :responses) do
        list when is_list(list) -> list
        _ -> []
      end

    state = %__MODULE__{
      spec: spec,
      scenario: scenario,
      responses_queue: responses_queue,
      on_throttle: Keyword.get(opts, :on_throttle) || Map.get(scenario, :on_throttle),
      phase: :booting,
      history: [{:init, spec.role}]
    }

    {:ok, state}
  end

  @impl true
  def handle_call(:history, _from, state) do
    {:reply, Enum.reverse(state.history), state}
  end

  def handle_call(:prompt_dispatch_count, _from, state) do
    {:reply, state.prompt_dispatch_count, state}
  end

  def handle_call(:state_name, _from, state) do
    {:reply, state.phase, state}
  end

  def handle_call({:enqueue_response, resp}, _from, state) do
    {:reply, :ok, %{state | responses_queue: state.responses_queue ++ [resp]}}
  end

  def handle_call(:probe_capabilities, _from, %{scenario: %{probe_error: reason}} = state) do
    state = record(state, {:probe_capabilities, {:error, reason}})
    {:reply, {:error, reason}, state}
  end

  def handle_call(:probe_capabilities, _from, state) do
    caps = build_capabilities(state.spec, state.scenario)
    state = %{state | capabilities: caps, phase: :probed} |> record({:probe_capabilities, {:ok, caps.protocol_version}})
    {:reply, {:ok, caps}, state}
  end

  def handle_call({:configure_session, %ConfigTarget{} = raw_target}, _from, %{phase: phase} = state)
      when phase in [:probed, :ready] do
    target = Protocol.normalize_target(raw_target)
    caps = state.capabilities
    scenario = state.scenario

    case evaluate_config(target, caps, scenario) do
      {:ok, %ActiveConfig{} = active} ->
        updated_caps = %{caps | active_model: active.wire_model, active_effort: active.effort}

        state =
          %{state | capabilities: updated_caps, active_config: active, phase: :ready}
          |> record({:configure_session, target, {:ok, active}})

        {:reply, {:ok, active}, state}

      {:error, {:config_mismatch, %Mismatch{} = mismatch}} ->
        state =
          %{state | active_config: nil, phase: :probed}
          |> record({:configure_session, target, {:error, {:config_mismatch, mismatch.reason}}})

        {:reply, {:error, {:config_mismatch, mismatch}}, state}
    end
  end

  def handle_call({:configure_session, target}, _from, state) do
    {:reply, {:error, {:invalid_state, state.phase}}, record(state, {:configure_session, target, :invalid_state})}
  end

  def handle_call({:send_prompt, %PromptRequest{} = req, opts}, from, %{phase: :ready, pending_prompt: nil} = state) do
    turn_num = state.turn_counter + 1
    turn_id = req.turn_id || "fake_turn_#{turn_num}"

    state = %{
      state
      | phase: :in_turn,
        turn_counter: turn_num,
        prompt_dispatch_count: state.prompt_dispatch_count + 1
    }

    {scripted, state} = pop_next_response(state, req)
    dispatch_scripted_response(scripted, req, turn_id, opts, from, state)
  end

  def handle_call({:send_prompt, _req, _opts}, _from, state) do
    {:reply, {:error, :session_not_verified}, state}
  end

  def handle_call({:cancel_turn, turn_id, _opts}, _from, %{phase: :in_turn, pending_prompt: %{} = pending} = state) do
    cancel_timer(pending.delay_timer)
    cancel_timer(pending.idle_timer)
    cancel_timer(pending.hard_timer)
    GenServer.reply(pending.from, {:error, :cancelled})

    state =
      %{state | phase: :ready, pending_prompt: nil}
      |> record({:cancel_turn, turn_id})

    {:reply, :ok, state}
  end

  def handle_call({:cancel_turn, turn_id, _opts}, _from, state) do
    {:reply, :ok, record(state, {:cancel_turn, turn_id})}
  end

  def handle_call({:stop_session, reason}, _from, state) do
    state =
      case state.pending_prompt do
        %{} = pending ->
          cancel_timer(pending.delay_timer)
          cancel_timer(pending.idle_timer)
          cancel_timer(pending.hard_timer)
          GenServer.reply(pending.from, {:error, :session_stopped})
          %{state | pending_prompt: nil}

        nil ->
          state
      end

    state = %{state | phase: :closing} |> record({:stop_session, reason})
    {:stop, :normal, :ok, state}
  end

  @impl true
  def handle_info({:deliver_delayed, turn_id, outcome}, %{pending_prompt: %{turn_id: turn_id} = pending} = state) do
    cancel_timer(pending.idle_timer)
    cancel_timer(pending.hard_timer)
    GenServer.reply(pending.from, outcome)

    state =
      %{state | phase: :ready, pending_prompt: nil}
      |> record({:send_prompt, pending.turn_id, outcome_tag(outcome)})

    {:noreply, state}
  end

  def handle_info({:fake_idle_timeout, turn_id}, %{pending_prompt: %{turn_id: turn_id} = pending} = state) do
    cancel_timer(pending.delay_timer)
    cancel_timer(pending.hard_timer)
    GenServer.reply(pending.from, {:error, :idle_stream_timeout})

    state =
      %{state | phase: :ready, pending_prompt: nil}
      |> record({:send_prompt, turn_id, :idle_stream_timeout})

    {:noreply, state}
  end

  def handle_info({:fake_hard_timeout, turn_id}, %{pending_prompt: %{turn_id: turn_id} = pending} = state) do
    cancel_timer(pending.delay_timer)
    cancel_timer(pending.idle_timer)
    GenServer.reply(pending.from, {:error, :turn_hard_timeout})

    state =
      %{state | phase: :ready, pending_prompt: nil}
      |> record({:send_prompt, turn_id, :turn_hard_timeout})

    {:noreply, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # ---------------------------------------------------------------------------
  # Scripted Response Execution
  # ---------------------------------------------------------------------------

  defp dispatch_scripted_response({:throttled, retry_after_ms}, _req, turn_id, _opts, from, state) do
    notify_throttle(state.on_throttle, retry_after_ms)

    err = %{
      "code" => 429,
      "message" => "Rate limit exceeded",
      "data" => %{"httpStatus" => 429, "retryAfterMs" => retry_after_ms}
    }

    GenServer.reply(from, {:error, {:throttled, retry_after_ms, err}})

    state =
      %{state | phase: :ready}
      |> record({:send_prompt, turn_id, {:throttled, retry_after_ms}})

    {:noreply, state}
  end

  defp dispatch_scripted_response({:stall, delay_ms}, req, turn_id, opts, from, state) do
    idle_ms = Keyword.get(opts, :idle_timeout_ms) || req.idle_timeout_ms || state.spec.idle_stream_timeout_ms
    hard_ms = Keyword.get(opts, :hard_timeout_ms) || req.hard_timeout_ms || state.spec.turn_hard_timeout_ms

    delay_timer =
      if is_integer(delay_ms) and delay_ms > 0 do
        result = build_prompt_result(req, turn_id, "Recovered after stall", state)
        Process.send_after(self(), {:deliver_delayed, turn_id, {:ok, result}}, delay_ms)
      else
        nil
      end

    idle_timer = Process.send_after(self(), {:fake_idle_timeout, turn_id}, idle_ms)
    hard_timer = Process.send_after(self(), {:fake_hard_timeout, turn_id}, hard_ms)

    pending = %{
      turn_id: turn_id,
      from: from,
      delay_timer: delay_timer,
      idle_timer: idle_timer,
      hard_timer: hard_timer
    }

    {:noreply, %{state | pending_prompt: pending}}
  end

  defp dispatch_scripted_response({:timeout, delay_ms}, req, turn_id, opts, from, state) do
    hard_ms = Keyword.get(opts, :hard_timeout_ms) || req.hard_timeout_ms || state.spec.turn_hard_timeout_ms

    delay_timer =
      if is_integer(delay_ms) and delay_ms > 0 do
        result = build_prompt_result(req, turn_id, "Late response", state)
        Process.send_after(self(), {:deliver_delayed, turn_id, {:ok, result}}, delay_ms)
      else
        nil
      end

    hard_timer = Process.send_after(self(), {:fake_hard_timeout, turn_id}, hard_ms)

    pending = %{
      turn_id: turn_id,
      from: from,
      delay_timer: delay_timer,
      idle_timer: nil,
      hard_timer: hard_timer
    }

    {:noreply, %{state | pending_prompt: pending}}
  end

  defp dispatch_scripted_response({:delayed, delay_ms, inner}, req, turn_id, opts, from, state) do
    idle_ms = Keyword.get(opts, :idle_timeout_ms) || req.idle_timeout_ms || state.spec.idle_stream_timeout_ms
    hard_ms = Keyword.get(opts, :hard_timeout_ms) || req.hard_timeout_ms || state.spec.turn_hard_timeout_ms

    outcome = materialize_outcome(inner, req, turn_id, state)
    delay_timer = Process.send_after(self(), {:deliver_delayed, turn_id, outcome}, delay_ms)
    idle_timer = Process.send_after(self(), {:fake_idle_timeout, turn_id}, idle_ms)
    hard_timer = Process.send_after(self(), {:fake_hard_timeout, turn_id}, hard_ms)

    pending = %{
      turn_id: turn_id,
      from: from,
      delay_timer: delay_timer,
      idle_timer: idle_timer,
      hard_timer: hard_timer
    }

    {:noreply, %{state | pending_prompt: pending}}
  end

  defp dispatch_scripted_response(:crash, _req, turn_id, _opts, from, state) do
    dispatch_scripted_response({:crash, :simulated_transport_drop}, nil, turn_id, [], from, state)
  end

  defp dispatch_scripted_response({:crash, reason}, _req, turn_id, _opts, from, state) do
    GenServer.reply(from, {:error, {:transport_dropped, reason}})

    state =
      %{state | phase: :closing}
      |> record({:send_prompt, turn_id, {:crash, reason}})

    {:stop, :normal, state}
  end

  defp dispatch_scripted_response({:exit, reason}, _req, turn_id, _opts, _from, state) do
    state = record(state, {:send_prompt, turn_id, {:exit, reason}})
    {:stop, reason, state}
  end

  defp dispatch_scripted_response(scripted, req, turn_id, _opts, from, state) do
    outcome = materialize_outcome(scripted, req, turn_id, state)

    if match?({:ok, _}, outcome) and is_function(req.stream_callback, 1) do
      {:ok, res} = outcome
      req.stream_callback.(%{"method" => "session/update", "text" => res.text})
    end

    GenServer.reply(from, outcome)

    state =
      %{state | phase: :ready}
      |> record({:send_prompt, turn_id, outcome_tag(outcome)})

    {:noreply, state}
  end

  defp materialize_outcome({:ok, %PromptResult{} = res}, _req, turn_id, state) do
    {:ok,
     %{
       res
       | turn_id: res.turn_id || turn_id,
         session_id: res.session_id || (state.capabilities && state.capabilities.session_id),
         active_config: res.active_config || state.active_config
     }}
  end

  defp materialize_outcome({:ok, payload}, req, turn_id, state) when is_map(payload) do
    text = Map.get(payload, :text) || Jason.encode!(payload)
    structured = Map.get(payload, :structured) || (if Map.has_key?(payload, :text), do: Protocol.maybe_decode_structured(text), else: stringify_keys(payload))
    usage = Map.get(payload, :usage) || default_usage(state)
    result = build_prompt_result(req, turn_id, text, state, structured: structured, usage: usage)
    {:ok, result}
  end

  defp materialize_outcome({:ok, text}, req, turn_id, state) when is_binary(text) do
    {:ok, build_prompt_result(req, turn_id, text, state)}
  end

  defp materialize_outcome({:error, reason}, _req, _turn_id, _state) do
    {:error, reason}
  end

  defp materialize_outcome(payload, req, turn_id, state) when is_map(payload) do
    materialize_outcome({:ok, payload}, req, turn_id, state)
  end

  defp materialize_outcome(text, req, turn_id, state) when is_binary(text) do
    materialize_outcome({:ok, text}, req, turn_id, state)
  end

  defp build_prompt_result(_req, turn_id, text, state, opts \\ []) do
    structured = Keyword.get_lazy(opts, :structured, fn -> Protocol.maybe_decode_structured(text) end)
    usage = Keyword.get_lazy(opts, :usage, fn -> default_usage(state) end)

    %PromptResult{
      turn_id: turn_id,
      session_id: state.capabilities && state.capabilities.session_id,
      stop_reason: "end_turn",
      text: text,
      structured: structured,
      usage: usage,
      active_config: state.active_config,
      duration_ms: 1
    }
  end

  defp default_usage(state) do
    delayed? = Map.get(state.scenario, :delayed_metering, false)
    credits = Map.get(state.scenario, :credits_per_turn, 0.05)

    %UsageReport{
      model: state.active_config && state.active_config.model,
      effort: state.active_config && state.active_config.effort,
      input_tokens: 250,
      output_tokens: 120,
      reported_credits: if(delayed?, do: nil, else: credits),
      reported_credits_micros: if(delayed?, do: nil, else: round(credits * 1_000_000)),
      provider_usage_id: "fake_usage_#{state.turn_counter}",
      metering_status: if(delayed?, do: :pending, else: :reported)
    }
  end

  defp pop_next_response(state, req) do
    cond do
      state.responses_queue != [] ->
        [head | tail] = state.responses_queue

        val =
          if is_function(head, 2) do
            head.(req, state)
          else
            if is_function(head, 1), do: head.(req), else: head
          end

        {val, %{state | responses_queue: tail}}

      is_function(Map.get(state.scenario, :responder), 2) ->
        {state.scenario.responder.(req, state), state}

      is_function(Map.get(state.scenario, :responder), 1) ->
        {state.scenario.responder.(req), state}

      Map.has_key?(state.scenario, :default_response) ->
        {state.scenario.default_response, state}

      true ->
        {{:ok, Jason.encode!(%{"status" => "ok", "echo" => req.prompt})}, state}
    end
  end

  # ---------------------------------------------------------------------------
  # Capability & Config Simulation
  # ---------------------------------------------------------------------------

  defp build_capabilities(spec, scenario) do
    proto = Map.get(scenario, :protocol_version, :v3)
    models = Map.get(scenario, :available_models, ["haiku_5_5", "opus_5_5"])

    efforts =
      if proto == :v3 do
        Map.get(scenario, :available_efforts, ["default", "low", "max"])
      else
        []
      end

    efforts_by_model = Map.get(scenario, :efforts_by_model, %{})
    effort_id = if proto == :v3, do: Map.get(scenario, :effort_config_id, "reasoning_effort"), else: nil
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

  defp evaluate_config(%ConfigTarget{} = target, %Capabilities{} = caps, scenario) do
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

          non_default_effort and not Enum.any?(model_efforts, &Protocol.effort_matches?(target.effort, &1)) ->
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
                    message: "FakePeer echoed model #{inspect(echoed_model)} instead of #{inspect(target.model)}"
                  }}}

              non_default_effort and not Protocol.effort_matches?(target.effort, echoed_effort) ->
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
                    message: "FakePeer echoed effort #{inspect(echoed_effort)} instead of #{inspect(target.effort)}"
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

  defp resolve_scenario(spec, opts, caller_pid) do
    cond do
      is_map(Keyword.get(opts, :scenario)) ->
        Keyword.get(opts, :scenario)

      is_map(Map.get(spec.metadata || %{}, :scenario)) ->
        Map.get(spec.metadata, :scenario)

      key = Keyword.get(opts, :scenario_key) || Map.get(spec.metadata || %{}, :scenario_key) ->
        get_scenario(key) || %{}

      spec.attempt_id && get_scenario(spec.attempt_id) ->
        get_scenario(spec.attempt_id)

      spec.task_id && get_scenario(spec.task_id) ->
        get_scenario(spec.task_id)

      spec.run_id && get_scenario(spec.run_id) ->
        get_scenario(spec.run_id)

      is_pid(caller_pid) && get_scenario(caller_pid) ->
        get_scenario(caller_pid)

      true ->
        %{}
    end
  end

  defp ensure_scenario_table do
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

  defp record(state, entry) do
    %{state | history: [entry | state.history]}
  end

  defp outcome_tag({:ok, _}), do: :ok
  defp outcome_tag({:error, reason}), do: {:error, reason}
  defp outcome_tag(other), do: other

  defp cancel_timer(ref) when is_reference(ref) do
    Process.cancel_timer(ref)
    :ok
  end

  defp cancel_timer(_), do: :ok

  defp notify_throttle(cb, retry_after_ms) when is_function(cb, 1) do
    try do
      cb.({:throttled, retry_after_ms})
    rescue
      _ -> :ok
    end
  end

  defp notify_throttle(_, _), do: :ok

  defp call_safe(pid, message, timeout) do
    GenServer.call(pid, message, timeout)
  catch
    :exit, {:noproc, _} -> {:error, :session_closed}
    :exit, {:normal, _} -> {:error, :session_closed}
    :exit, {:shutdown, _} -> {:error, :session_closed}
    :exit, {:timeout, _} -> {:error, :call_timeout}
  end

  defp stringify_keys(map) when is_map(map) do
    Map.new(map, fn
      {k, v} when is_atom(k) -> {Atom.to_string(k), stringify_keys(v)}
      {k, v} -> {k, stringify_keys(v)}
    end)
  end

  defp stringify_keys(list) when is_list(list), do: Enum.map(list, &stringify_keys/1)
  defp stringify_keys(other), do: other
end
