defmodule Beam.ACP.KiroPort.Cancellation do
  @moduledoc false

  def finish_cancelled_turn(state) do
    state =
      case state.pending_prompt do
        %{} = pending ->
          cancel_prompt_timers(pending)
          GenServer.reply(pending.from, {:error, :cancelled})
          %{state | pending_prompt: nil}

        nil ->
          state
      end

    reply_cancel_waiters(state, :ok)
  end

  def fail_pending_callers(state, error_reply) do
    state =
      case state.pending_op do
        %{} = op ->
          cancel_timer(op.timer)
          GenServer.reply(op.from, error_reply)
          %{state | pending_op: nil}

        nil ->
          state
      end

    state =
      case state.pending_prompt do
        %{} = pending ->
          cancel_prompt_timers(pending)
          GenServer.reply(pending.from, error_reply)
          %{state | pending_prompt: nil}

        nil ->
          state
      end

    cancel_timer(state.cancel_grace_timer)
    reply_cancel_waiters(%{state | cancel_grace_timer: nil}, :ok)
  end

  def reply_cancel_waiters(%{cancel_waiters: waiters} = state, reply) do
    Enum.each(Enum.reverse(waiters), fn from ->
      GenServer.reply(from, reply)
    end)

    %{state | cancel_waiters: []}
  end

  def reset_idle_timer(%{idle_timer: old_timer, idle_ms: idle_ms, rpc_id: rpc_id} = pending) do
    cancel_timer(old_timer)
    new_timer = Process.send_after(self(), {:idle_stream_timeout, rpc_id}, idle_ms)
    %{pending | idle_timer: new_timer}
  end

  def cancel_prompt_timers(pending) do
    cancel_timer(pending.idle_timer)
    cancel_timer(pending.hard_timer)
  end

  def cancel_timer(ref) when is_reference(ref) do
    Process.cancel_timer(ref)
    :ok
  end

  def cancel_timer(_), do: :ok

  def send_port_frame(%{port: port}, frame) when is_port(port) and is_binary(frame) do
    if Port.command(port, frame) do
      :ok
    else
      {:error, :port_command_failed}
    end
  rescue
    ArgumentError -> {:error, :port_closed}
  end

  def send_port_frame(_, _), do: {:error, :port_closed}

  def next_id(%{next_rpc_id: id} = state) do
    {id, %{state | next_rpc_id: id + 1}}
  end
end
