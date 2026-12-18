defmodule Beam.ACP.KiroPort.ProcessCleanup do
  @moduledoc false
  alias Beam.ACP.KiroPort.Launcher
  alias Beam.ACP.KiroPort.Session
  alias Beam.Redactor

  def kill_and_cleanup(%{cleaned_up: true} = state), do: state

  def kill_and_cleanup(state) do
    state = refresh_pgid(state)
    os_pid = state.os_pid || port_os_pid(state.port)

    if is_integer(state.pgid) and state.pgid > 0 and
         Session.pgid_alive?(state.pgid) do
      _ = Launcher.kill_cmd(["-TERM", "--", "-#{state.pgid}"])
      wait_until_pgid_dead(state.pgid, state.spec.sigterm_grace_ms)

      if Session.pgid_alive?(state.pgid) do
        _ = Launcher.kill_cmd(["-KILL", "--", "-#{state.pgid}"])
        wait_until_pgid_dead(state.pgid, 1_500)
      end
    end

    # Fallback when pgid_file was not written yet (early cancel/crash race before setpgid):
    # kill the Port OS PID directly AND retry any newly-written PGID.
    state = refresh_pgid(state)

    if is_integer(os_pid) and os_pid > 0 and Session.pid_alive?(os_pid) do
      _ = Launcher.kill_cmd(["-TERM", "--", "-#{os_pid}"])
      _ = Launcher.kill_cmd(["-TERM", "#{os_pid}"])
      wait_until_pid_dead(os_pid, state.spec.sigterm_grace_ms)

      state = refresh_pgid(state)

      if is_integer(state.pgid) and state.pgid > 0 and
           Session.pgid_alive?(state.pgid) do
        _ = Launcher.kill_cmd(["-KILL", "--", "-#{state.pgid}"])
        wait_until_pgid_dead(state.pgid, 1_500)
      end

      if Session.pid_alive?(os_pid) do
        _ = Launcher.kill_cmd(["-KILL", "--", "-#{os_pid}"])
        _ = Launcher.kill_cmd(["-KILL", "#{os_pid}"])
        wait_until_pid_dead(os_pid, 1_500)
      end
    end

    if is_port(state.port) do
      try do
        Port.close(state.port)
      catch
        _, _ -> :ok
      end
    end

    if not state.keep_tmp_dir and is_binary(state.tmp_dir) and File.exists?(state.tmp_dir) do
      _ = File.rm_rf(state.tmp_dir)
    end

    %{state | port: nil, cleaned_up: true}
  end

  defp wait_until_pgid_dead(pgid, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + max(timeout_ms, 0)
    do_wait_pgid_dead(pgid, deadline)
  end

  defp do_wait_pgid_dead(pgid, deadline) do
    if not Session.pgid_alive?(pgid) do
      :ok
    else
      if System.monotonic_time(:millisecond) >= deadline do
        :still_alive
      else
        Process.sleep(25)
        do_wait_pgid_dead(pgid, deadline)
      end
    end
  end

  defp wait_until_pid_dead(os_pid, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + max(timeout_ms, 0)
    do_wait_pid_dead(os_pid, deadline)
  end

  defp do_wait_pid_dead(os_pid, deadline) do
    if not Session.pid_alive?(os_pid) do
      :ok
    else
      if System.monotonic_time(:millisecond) >= deadline do
        :still_alive
      else
        Process.sleep(25)
        do_wait_pid_dead(os_pid, deadline)
      end
    end
  end

  def port_os_pid(port) when is_port(port) do
    case Port.info(port, :os_pid) do
      {:os_pid, pid} when is_integer(pid) and pid > 0 -> pid
      _ -> nil
    end
  rescue
    _ -> nil
  end

  def port_os_pid(_), do: nil

  def refresh_pgid(state) do
    case File.read(state.pgid_file) do
      {:ok, content} ->
        case Integer.parse(String.trim(content)) do
          {pgid, ""} when pgid > 0 -> %{state | pgid: pgid}
          _ -> state
        end

      _ ->
        state
    end
  end

  def read_redacted_stderr(stderr_file, max_bytes) when is_binary(stderr_file) do
    # Bound file read to max_bytes + 4 KiB overhead so BEAM never OOMs on runaway stderr
    read_limit = max_bytes + 4_096

    case File.open(stderr_file, [:read, :binary]) do
      {:ok, io} ->
        raw =
          try do
            case IO.binread(io, read_limit) do
              data when is_binary(data) -> data
              _ -> ""
            end
          after
            File.close(io)
          end

        file_size =
          case File.stat(stderr_file) do
            {:ok, %{size: size}} -> size
            _ -> byte_size(raw)
          end

        result = Redactor.redact_and_truncate(raw, max_bytes)

        %{
          content: result.content,
          was_truncated: result.was_truncated or file_size > byte_size(raw),
          byte_size: result.byte_size
        }

      {:error, _} ->
        %{content: "", was_truncated: false, byte_size: 0}
    end
  end
end
