defmodule Beam.Workers.WorkerServer.Notifications do
  @moduledoc false

  alias Beam.Scheduler

  def notify_scheduler_completion(server) do
    if server_alive?(server) do
      try do
        Scheduler.report_completion(server)
      catch
        _, _ -> :ok
      end
    end

    :ok
  end

  def notify_scheduler_throttle(server, run_id, retry_after_ms) do
    if server_alive?(server) do
      try do
        Scheduler.report_throttle(server, run_id: run_id, retry_after_ms: retry_after_ms)
      catch
        _, _ -> :ok
      end
    end

    :ok
  end

  def notify_completion_once(%{notified?: true} = state, _outcome), do: state

  def notify_completion_once(state, outcome) do
    msg = {:worker_finished, state.attempt_id, outcome}

    if is_pid(state.notify_pid) and Process.alive?(state.notify_pid) do
      send(state.notify_pid, msg)
    end

    if is_binary(state.run_id) and Process.whereis(Beam.RunRegistry) != nil do
      case Registry.lookup(Beam.RunRegistry, {:run, state.run_id}) do
        [{run_pid, _}] when run_pid != state.notify_pid -> send(run_pid, msg)
        _ -> :ok
      end
    end

    %{state | notified?: true}
  end

  def decode_json_list(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> list
      _ -> []
    end
  end

  def decode_json_list(_), do: []

  defp server_alive?(pid) when is_pid(pid), do: Process.alive?(pid)

  defp server_alive?(name) when is_atom(name), do: Process.whereis(name) != nil

  defp server_alive?(_), do: false

  def maybe_put_kw(kw, _k, nil), do: kw

  def maybe_put_kw(kw, k, v), do: Keyword.put(kw, k, v)
end
