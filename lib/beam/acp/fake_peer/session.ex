defmodule Beam.ACP.FakePeer.Session do
  @moduledoc false
  alias Beam.ACP.FakePeer.Scripts
  alias Beam.ACP.Client.ActiveConfig
  alias Beam.ACP.Client.Capabilities
  alias Beam.ACP.Client.ConfigTarget
  alias Beam.ACP.Client.Mismatch
  alias Beam.ACP.Client.PromptRequest
  alias Beam.ACP.Client.SessionSpec
  alias Beam.ACP.Protocol
  alias Beam.ACP.Supervisor, as: ACPSupervisor
  @scenario_table :beam_fake_peer_scenarios

  def register_scenario(key \\ self(), scenario) when is_map(scenario) do
    Beam.ACP.FakePeer.Capabilities.ensure_scenario_table()
    :ets.insert(@scenario_table, {key, scenario})
    :ok
  end

  def clear_scenario(key \\ self()) do
    if :ets.whereis(@scenario_table) != :undefined do
      :ets.delete(@scenario_table, key)
    end

    :ok
  end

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

  def start_link(%SessionSpec{} = spec, opts \\ []) do
    caller_pid = Keyword.get(opts, :caller_pid, self())
    GenServer.start_link(Beam.ACP.FakePeer, {spec, opts, caller_pid})
  end

  def start_session(%SessionSpec{} = spec, opts \\ []) do
    opts = Keyword.put_new(opts, :caller_pid, self())
    timeout_ms = Keyword.get(opts, :initialize_timeout_ms, spec.initialize_timeout_ms)

    start_result =
      case Keyword.get(opts, :supervisor) do
        sup when not is_nil(sup) ->
          ACPSupervisor.start_child(sup, Beam.ACP.FakePeer, spec, opts)

        nil ->
          if Keyword.get(opts, :use_default_supervisor, true) and
               Process.whereis(ACPSupervisor) != nil do
            ACPSupervisor.start_child(ACPSupervisor, Beam.ACP.FakePeer, spec, opts)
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

  def probe_capabilities(pid, timeout_ms \\ 15_000) when is_pid(pid) do
    Beam.ACP.FakePeer.Capabilities.call_safe(pid, :probe_capabilities, timeout_ms)
  end

  def configure_session(pid, %ConfigTarget{} = target, timeout_ms \\ 10_000) when is_pid(pid) do
    Beam.ACP.FakePeer.Capabilities.call_safe(pid, {:configure_session, target}, timeout_ms)
  end

  def send_prompt(pid, %PromptRequest{} = request, opts \\ []) when is_pid(pid) do
    Beam.ACP.FakePeer.Capabilities.call_safe(pid, {:send_prompt, request, opts}, :infinity)
  end

  def cancel_turn(pid, turn_id, opts \\ []) when is_pid(pid) and is_binary(turn_id) do
    case Beam.ACP.FakePeer.Capabilities.call_safe(pid, {:cancel_turn, turn_id, opts}, 10_000) do
      {:error, :session_closed} -> :ok
      other -> other
    end
  end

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

  def history(pid) when is_pid(pid) do
    GenServer.call(pid, :history, 5_000)
  end

  def prompt_dispatch_count(pid) when is_pid(pid) do
    GenServer.call(pid, :prompt_dispatch_count, 5_000)
  end

  def state_name(pid) when is_pid(pid) do
    GenServer.call(pid, :state_name, 5_000)
  end

  def enqueue_response(pid, response) when is_pid(pid) do
    GenServer.call(pid, {:enqueue_response, response}, 5_000)
  end

  # ---------------------------------------------------------------------------
  # GenServer Callbacks
  # ---------------------------------------------------------------------------

  def init({%SessionSpec{} = spec, opts, caller_pid}) do
    scenario = Beam.ACP.FakePeer.Capabilities.resolve_scenario(spec, opts, caller_pid)

    responses_queue =
      case Map.get(scenario, :responses) do
        list when is_list(list) -> list
        _ -> []
      end

    state = %Beam.ACP.FakePeer{
      spec: spec,
      scenario: scenario,
      responses_queue: responses_queue,
      on_throttle: Keyword.get(opts, :on_throttle) || Map.get(scenario, :on_throttle),
      phase: :booting,
      history: [{:init, spec.role}]
    }

    {:ok, state}
  end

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
    state = Beam.ACP.FakePeer.Capabilities.record(state, {:probe_capabilities, {:error, reason}})
    {:reply, {:error, reason}, state}
  end

  def handle_call(:probe_capabilities, _from, state) do
    caps = Beam.ACP.FakePeer.Capabilities.build_capabilities(state.spec, state.scenario)

    state =
      %{state | capabilities: caps, phase: :probed}
      |> Beam.ACP.FakePeer.Capabilities.record(
        {:probe_capabilities, {:ok, caps.protocol_version}}
      )

    {:reply, {:ok, caps}, state}
  end

  def handle_call(
        {:configure_session, %ConfigTarget{} = raw_target},
        _from,
        %{phase: phase} = state
      )
      when phase in [:probed, :ready] do
    target = Protocol.normalize_target(raw_target)
    caps = state.capabilities
    scenario = state.scenario

    case Beam.ACP.FakePeer.Capabilities.evaluate_config(target, caps, scenario) do
      {:ok, %ActiveConfig{} = active} ->
        updated_caps = %{caps | active_model: active.wire_model, active_effort: active.effort}

        state =
          %{state | capabilities: updated_caps, active_config: active, phase: :ready}
          |> Beam.ACP.FakePeer.Capabilities.record({:configure_session, target, {:ok, active}})

        {:reply, {:ok, active}, state}

      {:error, {:config_mismatch, %Mismatch{} = mismatch}} ->
        state =
          %{state | active_config: nil, phase: :probed}
          |> Beam.ACP.FakePeer.Capabilities.record(
            {:configure_session, target, {:error, {:config_mismatch, mismatch.reason}}}
          )

        {:reply, {:error, {:config_mismatch, mismatch}}, state}
    end
  end

  def handle_call({:configure_session, target}, _from, state) do
    {:reply, {:error, {:invalid_state, state.phase}},
     Beam.ACP.FakePeer.Capabilities.record(state, {:configure_session, target, :invalid_state})}
  end

  def handle_call(
        {:send_prompt, %PromptRequest{} = req, opts},
        from,
        %{phase: :ready, pending_prompt: nil} = state
      ) do
    turn_num = state.turn_counter + 1
    turn_id = req.turn_id || "fake_turn_#{turn_num}"

    state = %{
      state
      | phase: :in_turn,
        turn_counter: turn_num,
        prompt_dispatch_count: state.prompt_dispatch_count + 1
    }

    {scripted, state} = Scripts.pop_next_response(state, req)

    Scripts.dispatch_scripted_response(
      scripted,
      req,
      turn_id,
      opts,
      from,
      state
    )
  end

  def handle_call({:send_prompt, _req, _opts}, _from, state) do
    {:reply, {:error, :session_not_verified}, state}
  end

  def handle_call(
        {:cancel_turn, turn_id, _opts},
        _from,
        %{phase: :in_turn, pending_prompt: %{} = pending} = state
      ) do
    Beam.ACP.FakePeer.Capabilities.cancel_timer(pending.delay_timer)
    Beam.ACP.FakePeer.Capabilities.cancel_timer(pending.idle_timer)
    Beam.ACP.FakePeer.Capabilities.cancel_timer(pending.hard_timer)
    GenServer.reply(pending.from, {:error, :cancelled})

    state =
      %{state | phase: :ready, pending_prompt: nil}
      |> Beam.ACP.FakePeer.Capabilities.record({:cancel_turn, turn_id})

    {:reply, :ok, state}
  end

  def handle_call({:cancel_turn, turn_id, _opts}, _from, state) do
    {:reply, :ok, Beam.ACP.FakePeer.Capabilities.record(state, {:cancel_turn, turn_id})}
  end

  def handle_call({:stop_session, reason}, _from, state) do
    state =
      case state.pending_prompt do
        %{} = pending ->
          Beam.ACP.FakePeer.Capabilities.cancel_timer(pending.delay_timer)
          Beam.ACP.FakePeer.Capabilities.cancel_timer(pending.idle_timer)
          Beam.ACP.FakePeer.Capabilities.cancel_timer(pending.hard_timer)
          GenServer.reply(pending.from, {:error, :session_stopped})
          %{state | pending_prompt: nil}

        nil ->
          state
      end

    state =
      %{state | phase: :closing} |> Beam.ACP.FakePeer.Capabilities.record({:stop_session, reason})

    {:stop, :normal, :ok, state}
  end

  def handle_info(
        {:deliver_delayed, turn_id, outcome},
        %{pending_prompt: %{turn_id: turn_id} = pending} = state
      ) do
    Beam.ACP.FakePeer.Capabilities.cancel_timer(pending.idle_timer)
    Beam.ACP.FakePeer.Capabilities.cancel_timer(pending.hard_timer)
    GenServer.reply(pending.from, outcome)

    state =
      %{state | phase: :ready, pending_prompt: nil}
      |> Beam.ACP.FakePeer.Capabilities.record(
        {:send_prompt, pending.turn_id, Beam.ACP.FakePeer.Capabilities.outcome_tag(outcome)}
      )

    {:noreply, state}
  end

  def handle_info(
        {:fake_idle_timeout, turn_id},
        %{pending_prompt: %{turn_id: turn_id} = pending} = state
      ) do
    Beam.ACP.FakePeer.Capabilities.cancel_timer(pending.delay_timer)
    Beam.ACP.FakePeer.Capabilities.cancel_timer(pending.hard_timer)
    GenServer.reply(pending.from, {:error, :idle_stream_timeout})

    state =
      %{state | phase: :ready, pending_prompt: nil}
      |> Beam.ACP.FakePeer.Capabilities.record({:send_prompt, turn_id, :idle_stream_timeout})

    {:noreply, state}
  end

  def handle_info(
        {:fake_hard_timeout, turn_id},
        %{pending_prompt: %{turn_id: turn_id} = pending} = state
      ) do
    Beam.ACP.FakePeer.Capabilities.cancel_timer(pending.delay_timer)
    Beam.ACP.FakePeer.Capabilities.cancel_timer(pending.idle_timer)
    GenServer.reply(pending.from, {:error, :turn_hard_timeout})

    state =
      %{state | phase: :ready, pending_prompt: nil}
      |> Beam.ACP.FakePeer.Capabilities.record({:send_prompt, turn_id, :turn_hard_timeout})

    {:noreply, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}
end
