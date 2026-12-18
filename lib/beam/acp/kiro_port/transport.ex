defmodule Beam.ACP.KiroPort.Transport do
  @moduledoc false
  alias Beam.ACP.KiroPort.Cancellation
  alias Beam.ACP.KiroPort.Messages
  alias Beam.ACP.KiroPort.ProcessCleanup
  alias Beam.ACP.Protocol

  def handle_info({port, {:data, chunk}}, %{port: port} = state) when is_binary(chunk) do
    state = ProcessCleanup.refresh_pgid(state)

    case Protocol.feed(state.buffer, chunk) do
      {:ok, messages, new_buffer} ->
        state = %{state | buffer: new_buffer}
        process_messages(messages, state)

      {:error, reason, new_buffer} ->
        state = %{state | buffer: new_buffer}
        state = ProcessCleanup.kill_and_cleanup(state)
        state = Cancellation.fail_pending_callers(state, {:error, reason})
        {:stop, :normal, %{state | phase: :closing}}
    end
  end

  def handle_info({port, {:exit_status, status}}, %{port: port} = state) do
    stderr_info =
      ProcessCleanup.read_redacted_stderr(
        state.stderr_file,
        state.spec.max_stderr_bytes
      )

    state = %{state | port: nil}
    state = ProcessCleanup.kill_and_cleanup(state)

    state =
      case state.pending_prompt do
        %{cancelling: true} ->
          Cancellation.finish_cancelled_turn(state)

        _ ->
          Cancellation.fail_pending_callers(
            state,
            {:error, {:port_exited, status, stderr_info.content}}
          )
      end

    {:stop, :normal, %{state | phase: :closing}}
  end

  def handle_info({:op_timeout, rpc_id}, %{pending_op: %{rpc_id: rpc_id} = op} = state) do
    state = ProcessCleanup.kill_and_cleanup(%{state | pending_op: nil})
    GenServer.reply(op.from, {:error, {:timeout, op.kind}})
    {:stop, :normal, %{state | phase: :closing}}
  end

  def handle_info({:op_timeout, _stale_id}, state) do
    {:noreply, state}
  end

  def handle_info(
        {:idle_stream_timeout, rpc_id},
        %{pending_prompt: %{rpc_id: rpc_id} = pending} = state
      ) do
    Cancellation.cancel_prompt_timers(pending)
    state = ProcessCleanup.kill_and_cleanup(%{state | pending_prompt: nil})
    GenServer.reply(pending.from, {:error, :idle_stream_timeout})
    state = Cancellation.reply_cancel_waiters(state, :ok)
    {:stop, :normal, %{state | phase: :closing}}
  end

  def handle_info({:idle_stream_timeout, _stale_id}, state) do
    {:noreply, state}
  end

  def handle_info(
        {:turn_hard_timeout, rpc_id},
        %{pending_prompt: %{rpc_id: rpc_id} = pending} = state
      ) do
    Cancellation.cancel_prompt_timers(pending)
    state = ProcessCleanup.kill_and_cleanup(%{state | pending_prompt: nil})
    GenServer.reply(pending.from, {:error, :turn_hard_timeout})
    state = Cancellation.reply_cancel_waiters(state, :ok)
    {:stop, :normal, %{state | phase: :closing}}
  end

  def handle_info({:turn_hard_timeout, _stale_id}, state) do
    {:noreply, state}
  end

  def handle_info(:cancel_grace_timeout, %{pending_prompt: %{} = _pending} = state) do
    state = %{state | cancel_grace_timer: nil}
    state = ProcessCleanup.kill_and_cleanup(state)
    state = Cancellation.finish_cancelled_turn(state)
    {:stop, :normal, %{state | phase: :closing}}
  end

  def handle_info(:cancel_grace_timeout, state) do
    {:noreply, %{state | cancel_grace_timer: nil}}
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{caller_monitor_ref: ref} = state)
      when is_reference(ref) do
    state = ProcessCleanup.kill_and_cleanup(%{state | caller_monitor_ref: nil})
    state = Cancellation.fail_pending_callers(state, {:error, :caller_down})
    {:stop, :normal, %{state | phase: :closing}}
  end

  def handle_info({:EXIT, port, _reason}, %{port: port} = state) do
    {:noreply, state}
  end

  def handle_info(_msg, state) do
    {:noreply, state}
  end

  def terminate(_reason, state) do
    _ = Cancellation.fail_pending_callers(state, {:error, :session_terminated})
    _ = ProcessCleanup.kill_and_cleanup(state)
    :ok
  end

  # ---------------------------------------------------------------------------
  # Incoming JSON-RPC Message Dispatch
  # ---------------------------------------------------------------------------

  defp process_messages([], state), do: {:noreply, state}

  defp process_messages([msg | rest], state) do
    case Messages.handle_message(msg, state) do
      {:noreply, new_state} -> process_messages(rest, new_state)
      {:stop, reason, new_state} -> {:stop, reason, new_state}
    end
  end
end
