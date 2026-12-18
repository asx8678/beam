defmodule Beam.ACP.KiroPort.Session do
  @moduledoc false
  alias Beam.ACP.KiroPort.Cancellation
  alias Beam.ACP.KiroPort.Configuration
  alias Beam.ACP.KiroPort.Launcher
  alias Beam.ACP.KiroPort.ProcessCleanup
  alias Beam.ACP.Client.Capabilities
  alias Beam.ACP.Client.ConfigTarget
  alias Beam.ACP.Client.PromptRequest
  alias Beam.ACP.Client.SessionSpec
  alias Beam.ACP.Protocol
  alias Beam.ACP.Supervisor, as: ACPSupervisor
  @default_max_stream_bytes 4 * 1024 * 1024

  def start_link(%SessionSpec{} = spec, opts \\ []) do
    GenServer.start_link(Beam.ACP.KiroPort, {spec, opts})
  end

  def start_session(%SessionSpec{} = spec, opts \\ []) do
    opts =
      if Keyword.get(opts, :monitor_caller, true) do
        Keyword.put_new(opts, :caller_pid, self())
      else
        opts
      end

    timeout_ms = Keyword.get(opts, :initialize_timeout_ms, spec.initialize_timeout_ms)

    start_result =
      case Keyword.get(opts, :supervisor) do
        sup when not is_nil(sup) ->
          ACPSupervisor.start_child(sup, Beam.ACP.KiroPort, spec, opts)

        nil ->
          if Keyword.get(opts, :use_default_supervisor, true) and
               Process.whereis(ACPSupervisor) != nil do
            ACPSupervisor.start_child(ACPSupervisor, Beam.ACP.KiroPort, spec, opts)
          else
            GenServer.start(Beam.ACP.KiroPort, {spec, opts})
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

  def probe_capabilities(pid, timeout_ms \\ 15_000)
      when is_pid(pid) and is_integer(timeout_ms) and timeout_ms > 0 do
    Launcher.call_safe(
      pid,
      {:probe_capabilities, timeout_ms},
      timeout_ms + 5_000
    )
  end

  def configure_session(pid, %ConfigTarget{} = target, timeout_ms \\ 10_000)
      when is_pid(pid) and is_integer(timeout_ms) and timeout_ms > 0 do
    Launcher.call_safe(
      pid,
      {:configure_session, target, timeout_ms},
      timeout_ms + 5_000
    )
  end

  def send_prompt(pid, %PromptRequest{} = request, opts \\ []) when is_pid(pid) do
    Launcher.call_safe(pid, {:send_prompt, request, opts}, :infinity)
  end

  def cancel_turn(pid, turn_id, opts \\ []) when is_pid(pid) and is_binary(turn_id) do
    case Launcher.call_safe(pid, {:cancel_turn, turn_id, opts}, 30_000) do
      {:error, :session_closed} -> :ok
      other -> other
    end
  end

  def stop_session(pid, reason \\ :normal) when is_pid(pid) do
    if Process.alive?(pid) do
      try do
        GenServer.call(pid, {:stop_session, reason}, 10_000)
      catch
        :exit, _ -> :ok
      end
    else
      :ok
    end
  end

  def pgid(pid) when is_pid(pid), do: Launcher.call_safe(pid, :pgid, 5_000)

  def state_name(pid) when is_pid(pid), do: GenServer.call(pid, :state_name, 5_000)

  def stderr_log(pid) when is_pid(pid),
    do: Launcher.call_safe(pid, :stderr_log, 5_000)

  def pgid_alive?(pgid) when is_integer(pgid) and pgid > 0 do
    case Launcher.kill_cmd(["-0", "--", "-#{pgid}"]) do
      {_out, 0} -> true
      _ -> false
    end
  end

  def pid_alive?(os_pid) when is_integer(os_pid) and os_pid > 0 do
    case Launcher.kill_cmd(["-0", "#{os_pid}"]) do
      {_out, 0} -> true
      _ -> false
    end
  end

  def sanitized_env(extra_env \\ []) when is_list(extra_env) do
    unset_pairs =
      System.get_env()
      |> Enum.filter(fn {k, _v} -> Launcher.sensitive_env_key?(k) end)
      |> Enum.map(fn {k, _v} -> {String.to_charlist(k), false} end)

    safe_extra =
      extra_env
      |> Enum.reject(fn {k, _v} ->
        Launcher.sensitive_env_key?(to_string(k))
      end)
      |> Enum.map(fn {k, v} ->
        {String.to_charlist(to_string(k)), String.to_charlist(to_string(v))}
      end)

    forced = [
      {~c"GIT_TERMINAL_PROMPT", ~c"0"},
      {~c"GIT_CONFIG_NOSYSTEM", ~c"1"},
      {~c"GIT_CONFIG_GLOBAL", ~c"/dev/null"},
      {~c"NO_COLOR", ~c"1"}
    ]

    unset_pairs ++ safe_extra ++ forced
  end

  def scrubbed_cmd_env(extra_env \\ []) when is_list(extra_env) do
    unsets =
      System.get_env()
      |> Map.keys()
      |> Enum.filter(&Launcher.sensitive_env_key?/1)
      |> Enum.map(&{&1, nil})

    safe_extra =
      Enum.reject(extra_env, fn {k, _v} ->
        Launcher.sensitive_env_key?(to_string(k))
      end)

    unsets ++ safe_extra
  end

  def resolve_pgroup_launcher(tmp_dir) when is_binary(tmp_dir) do
    candidates =
      [
        Application.get_env(:beam, :pgroup_exec_path),
        Launcher.priv_pgroup_path(),
        Path.expand("priv/bin/pgroup_exec")
      ]
      |> Enum.filter(&(is_binary(&1) and &1 != ""))
      |> Enum.uniq()

    case Enum.find(candidates, &Launcher.executable_file?/1) do
      path when is_binary(path) ->
        {:ok, path}

      nil ->
        case Launcher.compile_pgroup_exec_fallback(tmp_dir) do
          {:ok, compiled} -> {:ok, compiled}
          {:error, _} -> Launcher.write_posix_wrapper_fallback(tmp_dir)
        end
    end
  end

  # ---------------------------------------------------------------------------
  # GenServer Callbacks
  # ---------------------------------------------------------------------------

  def init({%SessionSpec{} = spec, opts}) do
    Process.flag(:trap_exit, true)

    with {:ok, tmp_dir} <- Launcher.prepare_tmp_dir(spec),
         {:ok, cwd} <- Launcher.prepare_cwd(spec, tmp_dir),
         {:ok, launcher} <- resolve_pgroup_launcher(tmp_dir),
         {:ok, target_exe, target_args} <- Launcher.resolve_target_command(spec) do
      pgid_file = Path.join(tmp_dir, "acp.pgid")
      stderr_file = Path.join(tmp_dir, "acp_stderr.log")

      launcher_args = [
        pgid_file,
        stderr_file,
        Integer.to_string(spec.max_stderr_bytes),
        "--",
        target_exe | target_args
      ]

      port_opts = [
        :binary,
        :exit_status,
        :use_stdio,
        :hide,
        {:args, launcher_args},
        {:cd, cwd},
        {:env, sanitized_env(spec.env)}
      ]

      port = Port.open({:spawn_executable, launcher}, port_opts)

      os_pid = ProcessCleanup.port_os_pid(port)

      caller_monitor_ref =
        case Keyword.get(opts, :caller_pid) do
          pid when is_pid(pid) and pid != self() -> Process.monitor(pid)
          _ -> nil
        end

      state = %Beam.ACP.KiroPort{
        spec: spec,
        port: port,
        os_pid: os_pid,
        pgid: nil,
        tmp_dir: tmp_dir,
        pgid_file: pgid_file,
        stderr_file: stderr_file,
        cwd: cwd,
        buffer: Protocol.new_buffer(max_line_bytes: spec.max_line_bytes),
        phase: :booting,
        on_throttle: Keyword.get(opts, :on_throttle),
        caller_monitor_ref: caller_monitor_ref,
        keep_tmp_dir: Keyword.get(opts, :keep_tmp_dir, false)
      }

      {:ok, state}
    else
      {:error, reason} ->
        {:stop, reason}
    end
  end

  def handle_call(:state_name, _from, state) do
    {:reply, state.phase, state}
  end

  def handle_call(:pgid, _from, state) do
    state = ProcessCleanup.refresh_pgid(state)

    case state.pgid do
      pgid when is_integer(pgid) and pgid > 0 -> {:reply, {:ok, pgid}, state}
      _ -> {:reply, {:error, :pgid_unavailable}, state}
    end
  end

  def handle_call(:stderr_log, _from, state) do
    {:reply,
     {:ok,
      ProcessCleanup.read_redacted_stderr(
        state.stderr_file,
        state.spec.max_stderr_bytes
      )}, state}
  end

  def handle_call({:probe_capabilities, _timeout_ms}, _from, %{phase: :closing} = state) do
    {:reply, {:error, :session_closed}, state}
  end

  def handle_call(
        {:probe_capabilities, _timeout_ms},
        _from,
        %{capabilities: %Capabilities{} = caps, phase: phase} = state
      )
      when phase in [:probed, :ready] do
    {:reply, {:ok, caps}, state}
  end

  def handle_call(
        {:probe_capabilities, timeout_ms},
        from,
        %{phase: :booting, pending_op: nil} = state
      ) do
    {rpc_id, state} = Cancellation.next_id(state)

    frame =
      Protocol.initialize_request(rpc_id,
        allow_workspace_write: state.spec.allow_workspace_write,
        client_capabilities: state.spec.client_capabilities
      )

    case Cancellation.send_port_frame(state, frame) do
      :ok ->
        timer = Process.send_after(self(), {:op_timeout, rpc_id}, timeout_ms)

        pending = %{
          kind: :probe_init,
          rpc_id: rpc_id,
          from: from,
          timer: timer,
          timeout_ms: timeout_ms
        }

        {:noreply, %{state | pending_op: pending}}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call({:probe_capabilities, _timeout_ms}, _from, state) do
    {:reply, {:error, {:invalid_state, state.phase}}, state}
  end

  def handle_call(
        {:configure_session, %ConfigTarget{} = raw_target, timeout_ms},
        from,
        %{phase: phase, pending_op: nil} = state
      )
      when phase in [:probed, :ready] do
    target = Protocol.normalize_target(raw_target)
    caps = state.capabilities

    case Configuration.start_configuration(
           state,
           caps,
           target,
           from,
           timeout_ms
         ) do
      {:noreply, new_state} ->
        {:noreply, new_state}

      {:error, reason, new_state} ->
        {:reply, {:error, reason}, %{new_state | phase: :probed, active_config: nil}}
    end
  end

  def handle_call({:configure_session, _target, _timeout_ms}, _from, state) do
    {:reply, {:error, {:invalid_state, state.phase}}, state}
  end

  def handle_call(
        {:send_prompt, %PromptRequest{} = req, opts},
        from,
        %{phase: :ready, pending_prompt: nil} = state
      ) do
    {rpc_id, state} = Cancellation.next_id(state)
    turn_id = req.turn_id || Launcher.generate_turn_id()
    session_id = state.capabilities.session_id || "default"

    frame =
      Protocol.session_prompt_request(rpc_id, session_id, req.prompt,
        turn_id: turn_id,
        system_context: req.system_context,
        metadata: req.metadata
      )

    idle_ms =
      Keyword.get(opts, :idle_timeout_ms) ||
        req.idle_timeout_ms ||
        state.spec.idle_stream_timeout_ms

    hard_ms =
      Keyword.get(opts, :hard_timeout_ms) ||
        req.hard_timeout_ms ||
        state.spec.turn_hard_timeout_ms

    max_stream_bytes =
      Launcher.resolve_positive_int(
        Keyword.get(opts, :max_stream_bytes) ||
          Map.get(req.metadata || %{}, :max_stream_bytes) ||
          Map.get(state.spec.metadata || %{}, :max_stream_bytes),
        @default_max_stream_bytes
      )

    case Cancellation.send_port_frame(state, frame) do
      :ok ->
        idle_timer = Process.send_after(self(), {:idle_stream_timeout, rpc_id}, idle_ms)
        hard_timer = Process.send_after(self(), {:turn_hard_timeout, rpc_id}, hard_ms)

        pending_prompt = %{
          rpc_id: rpc_id,
          turn_id: turn_id,
          from: from,
          stream_callback: req.stream_callback,
          idle_ms: idle_ms,
          idle_timer: idle_timer,
          hard_timer: hard_timer,
          started_mono: System.monotonic_time(:millisecond),
          chunks: [],
          texts: [],
          stream_bytes: 0,
          max_stream_bytes: max_stream_bytes,
          usage: nil,
          cancelling: false
        }

        {:noreply, %{state | phase: :in_turn, pending_prompt: pending_prompt}}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call({:send_prompt, _req, _opts}, _from, state) do
    {:reply, {:error, :session_not_verified}, state}
  end

  def handle_call(
        {:cancel_turn, turn_id, opts},
        from,
        %{phase: :in_turn, pending_prompt: %{} = pending} = state
      ) do
    grace_ms = Keyword.get(opts, :cancel_grace_ms, state.spec.cancel_grace_ms)
    session_id = (state.capabilities && state.capabilities.session_id) || "default"

    # Send session/cancel notification only once if multiple cancel calls arrive
    state =
      if pending.cancelling do
        state
      else
        _ =
          Cancellation.send_port_frame(
            state,
            Protocol.session_cancel_notification(session_id, turn_id)
          )

        timer = Process.send_after(self(), :cancel_grace_timeout, grace_ms)

        %{
          state
          | pending_prompt: %{pending | cancelling: true},
            cancel_grace_timer: timer
        }
      end

    {:noreply, %{state | cancel_waiters: [from | state.cancel_waiters]}}
  end

  def handle_call({:cancel_turn, _turn_id, _opts}, _from, state) do
    {:reply, :ok, state}
  end

  def handle_call({:stop_session, _reason}, _from, state) do
    state = ProcessCleanup.kill_and_cleanup(state)
    state = Cancellation.fail_pending_callers(state, {:error, :session_stopped})
    {:stop, :normal, :ok, %{state | phase: :closing}}
  end
end
