defmodule Beam.ACP.FakePeer.Scripts do
  @moduledoc false
  alias Beam.ACP.FakePeer.Capabilities
  alias Beam.ACP.Client.PromptRequest
  alias Beam.ACP.Client.PromptResult
  alias Beam.ACP.Protocol
  alias Beam.ACP.UsageReport

  def dispatch_scripted_response({:throttled, retry_after_ms}, _req, turn_id, _opts, from, state) do
    Capabilities.notify_throttle(state.on_throttle, retry_after_ms)

    err = %{
      "code" => 429,
      "message" => "Rate limit exceeded",
      "data" => %{"httpStatus" => 429, "retryAfterMs" => retry_after_ms}
    }

    GenServer.reply(from, {:error, {:throttled, retry_after_ms, err}})

    state =
      %{state | phase: :ready}
      |> Capabilities.record({:send_prompt, turn_id, {:throttled, retry_after_ms}})

    {:noreply, state}
  end

  def dispatch_scripted_response({:stall, delay_ms}, req, turn_id, opts, from, state) do
    idle_ms =
      Keyword.get(opts, :idle_timeout_ms) || req.idle_timeout_ms ||
        state.spec.idle_stream_timeout_ms

    hard_ms =
      Keyword.get(opts, :hard_timeout_ms) || req.hard_timeout_ms ||
        state.spec.turn_hard_timeout_ms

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

  def dispatch_scripted_response({:timeout, delay_ms}, req, turn_id, opts, from, state) do
    hard_ms =
      Keyword.get(opts, :hard_timeout_ms) || req.hard_timeout_ms ||
        state.spec.turn_hard_timeout_ms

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

  def dispatch_scripted_response({:delayed, delay_ms, inner}, req, turn_id, opts, from, state) do
    idle_ms =
      Keyword.get(opts, :idle_timeout_ms) || req.idle_timeout_ms ||
        state.spec.idle_stream_timeout_ms

    hard_ms =
      Keyword.get(opts, :hard_timeout_ms) || req.hard_timeout_ms ||
        state.spec.turn_hard_timeout_ms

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

  def dispatch_scripted_response(:crash, _req, turn_id, _opts, from, state) do
    dispatch_scripted_response({:crash, :simulated_transport_drop}, nil, turn_id, [], from, state)
  end

  def dispatch_scripted_response({:crash, reason}, _req, turn_id, _opts, from, state) do
    GenServer.reply(from, {:error, {:transport_dropped, reason}})

    state =
      %{state | phase: :closing}
      |> Capabilities.record({:send_prompt, turn_id, {:crash, reason}})

    {:stop, :normal, state}
  end

  def dispatch_scripted_response({:exit, reason}, _req, turn_id, _opts, _from, state) do
    state = Capabilities.record(state, {:send_prompt, turn_id, {:exit, reason}})
    {:stop, reason, state}
  end

  def dispatch_scripted_response(scripted, req, turn_id, _opts, from, state) do
    outcome = materialize_outcome(scripted, req, turn_id, state)

    if match?({:ok, _}, outcome) and is_function(req.stream_callback, 1) do
      {:ok, res} = outcome
      req.stream_callback.(%{"method" => "session/update", "text" => res.text})
    end

    GenServer.reply(from, outcome)

    state =
      %{state | phase: :ready}
      |> Capabilities.record({:send_prompt, turn_id, Capabilities.outcome_tag(outcome)})

    {:noreply, state}
  end

  defp materialize_outcome({:ok, %PromptResult{} = res}, req, turn_id, state) do
    updated = %{
      res
      | turn_id: res.turn_id || turn_id,
        session_id: res.session_id || (state.capabilities && state.capabilities.session_id),
        active_config: res.active_config || state.active_config
    }

    maybe_apply_scripted_file_edits({:ok, updated}, req, state)
  end

  defp materialize_outcome({:ok, payload}, req, turn_id, state) when is_map(payload) do
    text = Map.get(payload, :text) || Jason.encode!(payload)

    structured =
      Map.get(payload, :structured) ||
        if Map.has_key?(payload, :text),
          do: Protocol.maybe_decode_structured(text),
          else: Capabilities.stringify_keys(payload)

    usage = Map.get(payload, :usage) || default_usage(state)
    result = build_prompt_result(req, turn_id, text, state, structured: structured, usage: usage)
    maybe_apply_scripted_file_edits({:ok, result}, req, state)
  end

  defp materialize_outcome({:ok, text}, req, turn_id, state) when is_binary(text) do
    maybe_apply_scripted_file_edits(
      {:ok, build_prompt_result(req, turn_id, text, state)},
      req,
      state
    )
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
    structured =
      Keyword.get_lazy(opts, :structured, fn -> Protocol.maybe_decode_structured(text) end)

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

    session_id =
      (state.capabilities && state.capabilities.session_id) ||
        state.spec.session_id ||
        "fake_sess"

    %UsageReport{
      model: state.active_config && state.active_config.model,
      effort: state.active_config && state.active_config.effort,
      input_tokens: 250,
      output_tokens: 120,
      reported_credits: if(delayed?, do: nil, else: credits),
      reported_credits_micros: if(delayed?, do: nil, else: round(credits * 1_000_000)),
      provider_usage_id: "fake_usage_#{session_id}_#{state.turn_counter}",
      metering_status: if(delayed?, do: :pending, else: :reported)
    }
  end

  defp maybe_apply_scripted_file_edits(
         {:ok, %PromptResult{structured: %{"file_edits" => edits}} = res},
         %PromptRequest{} = req,
         state
       )
       when is_map(edits) do
    if state.spec.allow_workspace_write == true do
      worktree_path =
        Map.get(req.metadata || %{}, :worktree_path) ||
          Map.get(req.metadata || %{}, "worktree_path") ||
          state.spec.cwd

      if is_binary(worktree_path) and File.dir?(worktree_path) do
        case apply_contained_file_edits(worktree_path, edits) do
          :ok -> {:ok, res}
          {:error, reason} -> {:error, reason}
        end
      else
        {:ok, res}
      end
    else
      {:ok, res}
    end
  end

  defp maybe_apply_scripted_file_edits(outcome, _req, _state), do: outcome

  defp apply_contained_file_edits(worktree_path, edits) do
    with {:ok, real_root} <- canonical_existing_dir(worktree_path) do
      Enum.reduce_while(edits, :ok, fn {rel_path, content}, :ok ->
        cond do
          not is_binary(rel_path) or not is_binary(content) ->
            {:halt, {:error, {:invalid_scripted_file_edit, rel_path, :invalid_types}}}

          true ->
            case resolve_safe_edit_target(real_root, rel_path) do
              {:ok, abs_target} ->
                File.mkdir_p!(Path.dirname(abs_target))
                File.write!(abs_target, content)
                {:cont, :ok}

              {:error, reason} ->
                {:halt, {:error, {:invalid_scripted_file_edit, rel_path, reason}}}
            end
        end
      end)
    end
  end

  defp resolve_safe_edit_target(real_root, rel_path) do
    with {:ok, norm} <- Beam.Git.Worktree.normalize_path(rel_path),
         true <- norm != "." do
      segments = String.split(norm, "/", trim: true)

      case check_no_symlinks_in_path(real_root, segments) do
        :ok ->
          abs_path = Path.join(real_root, norm)

          if String.starts_with?(abs_path, real_root <> "/") do
            {:ok, abs_path}
          else
            {:error, :escapes_worktree_root}
          end

        {:error, reason} ->
          {:error, reason}
      end
    else
      false -> {:error, :cannot_overwrite_worktree_root}
      {:error, reason} -> {:error, reason}
    end
  end

  defp check_no_symlinks_in_path(root, segments) do
    segments
    |> Enum.reduce_while({:ok, root}, fn seg, {:ok, current} ->
      next = Path.join(current, seg)

      case File.lstat(next) do
        {:ok, %File.Stat{type: :symlink}} ->
          {:halt, {:error, :symlink_not_allowed}}

        {:ok, _} ->
          {:cont, {:ok, next}}

        {:error, :enoent} ->
          {:cont, {:ok, next}}

        {:error, reason} ->
          {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, _} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp canonical_existing_dir(path) do
    expanded = Path.expand(path)

    case :file.read_link_info(expanded) do
      {:ok, _} -> {:ok, resolve_realpath_dir(expanded, 0)}
      {:error, reason} -> {:error, {:worktree_unavailable, reason}}
    end
  end

  defp resolve_realpath_dir(path, hops) when hops > 40, do: path

  defp resolve_realpath_dir(path, hops) do
    parts = Path.split(path)

    case parts do
      ["/" | rest] ->
        Enum.reduce(rest, "/", fn seg, acc ->
          candidate = Path.join(acc, seg)

          case File.lstat(candidate) do
            {:ok, %File.Stat{type: :symlink}} ->
              case File.read_link(candidate) do
                {:ok, target} ->
                  next =
                    if Path.type(target) == :absolute do
                      target
                    else
                      Path.join(acc, target)
                    end

                  resolve_realpath_dir(Path.expand(next), hops + 1)

                _ ->
                  candidate
              end

            _ ->
              candidate
          end
        end)

      _ ->
        path
    end
  end

  def pop_next_response(state, req) do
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
end
