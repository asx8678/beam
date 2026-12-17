defmodule Beam.ACP.KiroPort do
  @moduledoc """
  `GenServer` implementing `Beam.ACP.Client` over a real OS `Port` speaking
  NDJSON JSON-RPC 2.0 on `stdin`/`stdout`.

  Key safety invariants:
  - Launches through `priv/bin/pgroup_exec` (with compile/POSIX wrapper fallback)
    so the ACP process and all nested children live in an isolated process group.
  - NEVER sets `:stderr_to_stdout`; `stderr` is redirected by `pgroup_exec` to
    `<tmp_dir>/acp_stderr.log`, read with byte caps and redacted via
    `Beam.Redactor`.
  - Strips project, connector, operator, and Git-push credentials from the
    child environment via explicit `{key, false}` unset entries.
  - Enforces `:booting -> :probed -> :configuring -> :ready -> :in_turn -> :closing`.
    Prompts cannot be dispatched until model and effort are verified.
  - Escalates cancellation (`session/cancel` -> grace -> `SIGTERM -pgid` ->
    grace -> `SIGKILL -pgid`) and verifies `ESRCH` (`kill -0 -pgid`).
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

  alias Beam.ACP.Protocol
  alias Beam.ACP.Supervisor, as: ACPSupervisor
  alias Beam.Redactor

  @kill_bin "/bin/kill"
  @macos_clt_cc "/Library/Developer/CommandLineTools/usr/bin/cc"
  @macos_clt_sdk "/Library/Developer/CommandLineTools/SDKs/MacOSX.sdk"

  @sensitive_env_regex ~r/(TOKEN|SECRET|PASSWORD|PASSWD|(^|_)PAT$|AZURE|ADO_|GITHUB_|GITLAB_|BITBUCKET_|GIT_ASKPASS|SSH_ASKPASS|GIT_CREDENTIAL|GIT_SSH|SSH_AUTH_SOCK|SSH_AGENT_PID|OPERATOR_|BEAM_|DATABASE_URL|API_KEY|PRIVATE_KEY|COOKIE|AWS_SECRET_ACCESS_KEY|AWS_SESSION_TOKEN)/i

  defstruct [
    :spec,
    :port,
    :os_pid,
    :pgid,
    :tmp_dir,
    :pgid_file,
    :stderr_file,
    :cwd,
    :buffer,
    :capabilities,
    :active_config,
    :pending_op,
    :pending_prompt,
    :cancel_grace_timer,
    :on_throttle,
    phase: :booting,
    next_rpc_id: 1,
    cancel_waiters: [],
    keep_tmp_dir: false,
    cleaned_up: false
  ]

  # ---------------------------------------------------------------------------
  # Public API & Behaviour Callbacks
  # ---------------------------------------------------------------------------

  @spec start_link(SessionSpec.t(), keyword()) :: GenServer.on_start()
  def start_link(%SessionSpec{} = spec, opts \\ []) do
    GenServer.start_link(__MODULE__, {spec, opts})
  end

  @impl Beam.ACP.Client
  def start_session(%SessionSpec{} = spec, opts \\ []) do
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
  def probe_capabilities(pid, timeout_ms \\ 15_000)
      when is_pid(pid) and is_integer(timeout_ms) and timeout_ms > 0 do
    call_safe(pid, {:probe_capabilities, timeout_ms}, timeout_ms + 5_000)
  end

  @impl Beam.ACP.Client
  def configure_session(pid, %ConfigTarget{} = target, timeout_ms \\ 10_000)
      when is_pid(pid) and is_integer(timeout_ms) and timeout_ms > 0 do
    call_safe(pid, {:configure_session, target, timeout_ms}, timeout_ms + 5_000)
  end

  @impl Beam.ACP.Client
  def send_prompt(pid, %PromptRequest{} = request, opts \\ []) when is_pid(pid) do
    call_safe(pid, {:send_prompt, request, opts}, :infinity)
  end

  @impl Beam.ACP.Client
  def cancel_turn(pid, turn_id, opts \\ []) when is_pid(pid) and is_binary(turn_id) do
    case call_safe(pid, {:cancel_turn, turn_id, opts}, 30_000) do
      {:error, :session_closed} -> :ok
      other -> other
    end
  end

  @impl Beam.ACP.Client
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

  @doc """
  Returns the OS process group ID (PGID) of the spawned ACP session.
  """
  @spec pgid(pid()) :: {:ok, pos_integer()} | {:error, term()}
  def pgid(pid) when is_pid(pid), do: call_safe(pid, :pgid, 5_000)

  @doc """
  Returns the current lifecycle phase (`:booting | :probed | :configuring | :ready | :in_turn | :closing`).
  """
  @spec state_name(pid()) :: atom()
  def state_name(pid) when is_pid(pid), do: GenServer.call(pid, :state_name, 5_000)

  @doc """
  Reads the bounded, redacted `acp_stderr.log` content for this session.
  """
  @spec stderr_log(pid()) :: {:ok, %{content: String.t(), was_truncated: boolean(), byte_size: non_neg_integer()}} | {:error, term()}
  def stderr_log(pid) when is_pid(pid), do: call_safe(pid, :stderr_log, 5_000)

  @doc """
  Checks whether any process remains alive in OS process group `-pgid` via
  `kill -0 -- -<pgid>`. Returns `false` when `ESRCH` (zero surviving processes).
  """
  @spec pgid_alive?(pos_integer()) :: boolean()
  def pgid_alive?(pgid) when is_integer(pgid) and pgid > 0 do
    case kill_cmd(["-0", "--", "-#{pgid}"]) do
      {_out, 0} -> true
      _ -> false
    end
  end

  @doc """
  Checks whether a single OS PID is still alive via `kill -0 <pid>`.
  """
  @spec pid_alive?(pos_integer()) :: boolean()
  def pid_alive?(os_pid) when is_integer(os_pid) and os_pid > 0 do
    case kill_cmd(["-0", "#{os_pid}"]) do
      {_out, 0} -> true
      _ -> false
    end
  end

  @doc """
  Builds the sanitized Erlang Port `env` list that unsets project, connector,
  operator, and Git push secrets while keeping non-secret runtime vars.
  """
  @spec sanitized_env([{String.t(), String.t()}]) :: [{charlist(), charlist() | false}]
  def sanitized_env(extra_env \\ []) when is_list(extra_env) do
    unset_pairs =
      System.get_env()
      |> Enum.filter(fn {k, _v} -> sensitive_env_key?(k) end)
      |> Enum.map(fn {k, _v} -> {String.to_charlist(k), false} end)

    safe_extra =
      extra_env
      |> Enum.reject(fn {k, _v} -> sensitive_env_key?(to_string(k)) end)
      |> Enum.map(fn {k, v} -> {String.to_charlist(to_string(k)), String.to_charlist(to_string(v))} end)

    forced = [
      {~c"GIT_TERMINAL_PROMPT", ~c"0"},
      {~c"NO_COLOR", ~c"1"}
    ]

    unset_pairs ++ safe_extra ++ forced
  end

  @doc """
  Resolves the `pgroup_exec` launcher binary, compiling on demand or creating a
  POSIX wrapper fallback inside `tmp_dir` if the precompiled binary is missing.
  """
  @spec resolve_pgroup_launcher(String.t()) :: {:ok, String.t()} | {:error, term()}
  def resolve_pgroup_launcher(tmp_dir) when is_binary(tmp_dir) do
    candidates =
      [
        Application.get_env(:beam, :pgroup_exec_path),
        priv_pgroup_path(),
        Path.expand("priv/bin/pgroup_exec")
      ]
      |> Enum.filter(&(is_binary(&1) and &1 != ""))
      |> Enum.uniq()

    case Enum.find(candidates, &executable_file?/1) do
      path when is_binary(path) ->
        {:ok, path}

      nil ->
        case compile_pgroup_exec_fallback(tmp_dir) do
          {:ok, compiled} -> {:ok, compiled}
          {:error, _} -> write_posix_wrapper_fallback(tmp_dir)
        end
    end
  end

  # ---------------------------------------------------------------------------
  # GenServer Callbacks
  # ---------------------------------------------------------------------------

  @impl true
  def init({%SessionSpec{} = spec, opts}) do
    Process.flag(:trap_exit, true)

    with {:ok, tmp_dir} <- prepare_tmp_dir(spec),
         {:ok, cwd} <- prepare_cwd(spec, tmp_dir),
         {:ok, launcher} <- resolve_pgroup_launcher(tmp_dir),
         {:ok, target_exe, target_args} <- resolve_target_command(spec) do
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

      os_pid =
        case Port.info(port, :os_pid) do
          {:os_pid, pid} -> pid
          _ -> nil
        end

      state = %__MODULE__{
        spec: spec,
        port: port,
        os_pid: os_pid,
        pgid: os_pid,
        tmp_dir: tmp_dir,
        pgid_file: pgid_file,
        stderr_file: stderr_file,
        cwd: cwd,
        buffer: Protocol.new_buffer(max_line_bytes: spec.max_line_bytes),
        phase: :booting,
        on_throttle: Keyword.get(opts, :on_throttle),
        keep_tmp_dir: Keyword.get(opts, :keep_tmp_dir, false)
      }

      {:ok, state}
    else
      {:error, reason} ->
        {:stop, reason}
    end
  end

  @impl true
  def handle_call(:state_name, _from, state) do
    {:reply, state.phase, state}
  end

  def handle_call(:pgid, _from, state) do
    state = refresh_pgid(state)

    case state.pgid do
      pgid when is_integer(pgid) and pgid > 0 -> {:reply, {:ok, pgid}, state}
      _ -> {:reply, {:error, :pgid_unavailable}, state}
    end
  end

  def handle_call(:stderr_log, _from, state) do
    {:reply, {:ok, read_redacted_stderr(state.stderr_file, state.spec.max_stderr_bytes)}, state}
  end

  def handle_call({:probe_capabilities, _timeout_ms}, _from, %{phase: :closing} = state) do
    {:reply, {:error, :session_closed}, state}
  end

  def handle_call({:probe_capabilities, _timeout_ms}, _from, %{capabilities: %Capabilities{} = caps, phase: phase} = state)
      when phase in [:probed, :ready] do
    {:reply, {:ok, caps}, state}
  end

  def handle_call({:probe_capabilities, timeout_ms}, from, %{phase: :booting, pending_op: nil} = state) do
    {rpc_id, state} = next_id(state)

    frame =
      Protocol.initialize_request(rpc_id,
        allow_workspace_write: state.spec.allow_workspace_write,
        client_capabilities: state.spec.client_capabilities
      )

    case send_port_frame(state, frame) do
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

  def handle_call({:configure_session, %ConfigTarget{} = raw_target, timeout_ms}, from, %{phase: phase, pending_op: nil} = state)
      when phase in [:probed, :ready] do
    target = Protocol.normalize_target(raw_target)
    caps = state.capabilities

    case start_configuration(state, caps, target, from, timeout_ms) do
      {:noreply, new_state} ->
        {:noreply, new_state}

      {:error, reason, new_state} ->
        {:reply, {:error, reason}, new_state}
    end
  end

  def handle_call({:configure_session, _target, _timeout_ms}, _from, state) do
    {:reply, {:error, {:invalid_state, state.phase}}, state}
  end

  def handle_call({:send_prompt, %PromptRequest{} = req, opts}, from, %{phase: :ready, pending_prompt: nil} = state) do
    {rpc_id, state} = next_id(state)
    turn_id = req.turn_id || generate_turn_id()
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

    case send_port_frame(state, frame) do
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

  def handle_call({:cancel_turn, turn_id, opts}, from, %{phase: :in_turn, pending_prompt: %{} = pending} = state) do
    grace_ms = Keyword.get(opts, :cancel_grace_ms, state.spec.cancel_grace_ms)
    session_id = (state.capabilities && state.capabilities.session_id) || "default"

    # Send session/cancel notification only once if multiple cancel calls arrive
    state =
      if pending.cancelling do
        state
      else
        _ = send_port_frame(state, Protocol.session_cancel_notification(session_id, turn_id))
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
    state = kill_and_cleanup(state)
    state = fail_pending_callers(state, {:error, :session_stopped})
    {:stop, :normal, :ok, %{state | phase: :closing}}
  end

  @impl true
  def handle_info({port, {:data, chunk}}, %{port: port} = state) when is_binary(chunk) do
    state = refresh_pgid(state)

    case Protocol.feed(state.buffer, chunk) do
      {:ok, messages, new_buffer} ->
        state = %{state | buffer: new_buffer}
        process_messages(messages, state)

      {:error, reason, new_buffer} ->
        state = %{state | buffer: new_buffer}
        state = kill_and_cleanup(state)
        state = fail_pending_callers(state, {:error, reason})
        {:stop, :normal, %{state | phase: :closing}}
    end
  end

  def handle_info({port, {:exit_status, status}}, %{port: port} = state) do
    stderr_info = read_redacted_stderr(state.stderr_file, state.spec.max_stderr_bytes)

    state = %{state | port: nil}
    state = kill_and_cleanup(state)

    state =
      case state.pending_prompt do
        %{cancelling: true} ->
          finish_cancelled_turn(state)

        _ ->
          fail_pending_callers(state, {:error, {:port_exited, status, stderr_info.content}})
      end

    {:stop, :normal, %{state | phase: :closing}}
  end

  def handle_info({:op_timeout, rpc_id}, %{pending_op: %{rpc_id: rpc_id} = op} = state) do
    state = kill_and_cleanup(%{state | pending_op: nil})
    GenServer.reply(op.from, {:error, {:timeout, op.kind}})
    {:stop, :normal, %{state | phase: :closing}}
  end

  def handle_info({:op_timeout, _stale_id}, state) do
    {:noreply, state}
  end

  def handle_info({:idle_stream_timeout, rpc_id}, %{pending_prompt: %{rpc_id: rpc_id} = pending} = state) do
    cancel_prompt_timers(pending)
    state = kill_and_cleanup(%{state | pending_prompt: nil})
    GenServer.reply(pending.from, {:error, :idle_stream_timeout})
    state = reply_cancel_waiters(state, :ok)
    {:stop, :normal, %{state | phase: :closing}}
  end

  def handle_info({:idle_stream_timeout, _stale_id}, state) do
    {:noreply, state}
  end

  def handle_info({:turn_hard_timeout, rpc_id}, %{pending_prompt: %{rpc_id: rpc_id} = pending} = state) do
    cancel_prompt_timers(pending)
    state = kill_and_cleanup(%{state | pending_prompt: nil})
    GenServer.reply(pending.from, {:error, :turn_hard_timeout})
    state = reply_cancel_waiters(state, :ok)
    {:stop, :normal, %{state | phase: :closing}}
  end

  def handle_info({:turn_hard_timeout, _stale_id}, state) do
    {:noreply, state}
  end

  def handle_info(:cancel_grace_timeout, %{pending_prompt: %{} = _pending} = state) do
    state = %{state | cancel_grace_timer: nil}
    state = kill_and_cleanup(state)
    state = finish_cancelled_turn(state)
    {:stop, :normal, %{state | phase: :closing}}
  end

  def handle_info(:cancel_grace_timeout, state) do
    {:noreply, %{state | cancel_grace_timer: nil}}
  end

  def handle_info({:EXIT, port, _reason}, %{port: port} = state) do
    {:noreply, state}
  end

  def handle_info(_msg, state) do
    {:noreply, state}
  end

  @impl true
  def terminate(_reason, state) do
    _ = fail_pending_callers(state, {:error, :session_terminated})
    _ = kill_and_cleanup(state)
    :ok
  end

  # ---------------------------------------------------------------------------
  # Incoming JSON-RPC Message Dispatch
  # ---------------------------------------------------------------------------

  defp process_messages([], state), do: {:noreply, state}

  defp process_messages([msg | rest], state) do
    {:noreply, new_state} = handle_message(msg, state)
    process_messages(rest, new_state)
  end

  # Handle incoming agent-to-client requests safely (deny write/terminal on read-only sessions)
  defp handle_message({:request, id, method, _params}, state) do
    if state.spec.allow_workspace_write == false do
      err = Protocol.encode_error(id, -32601, "Method #{method} not permitted in read-only session")
      _ = send_port_frame(state, err)
    else
      err = Protocol.encode_error(id, -32601, "Client method #{method} not implemented")
      _ = send_port_frame(state, err)
    end

    {:noreply, state}
  end

  # Handle streaming & metadata notifications
  defp handle_message({:notification, "_kiro.dev/metadata", params}, state) do
    usage =
      Protocol.extract_usage(params,
        model: state.active_config && state.active_config.model,
        effort: state.active_config && state.active_config.effort
      )

    state =
      case state.pending_prompt do
        %{} = pending when not is_nil(usage) ->
          pending = reset_idle_timer(pending)
          %{state | pending_prompt: %{pending | usage: usage}}

        %{} = pending ->
          %{state | pending_prompt: reset_idle_timer(pending)}

        nil ->
          state
      end

    {:noreply, state}
  end

  defp handle_message({:notification, method, params}, %{pending_prompt: %{} = pending} = state) do
    pending = reset_idle_timer(pending)
    chunk_text = Protocol.extract_notification_text(method, params)

    if is_function(pending.stream_callback, 1) do
      try do
        pending.stream_callback.(%{"method" => method, "params" => params, "text" => chunk_text})
      rescue
        _ -> :ok
      end
    end

    pending = %{
      pending
      | chunks: [%{"method" => method, "params" => params} | pending.chunks],
        texts: if(is_binary(chunk_text), do: [chunk_text | pending.texts], else: pending.texts)
    }

    {:noreply, %{state | pending_prompt: pending}}
  end

  defp handle_message({:notification, _method, _params}, state) do
    {:noreply, state}
  end

  # Probe step 1: initialize response -> send session/new
  defp handle_message(
         {:response, rpc_id, init_result},
         %{pending_op: %{kind: :probe_init, rpc_id: rpc_id} = op} = state
       ) do
    {next_rpc_id, state} = next_id(state)
    frame = Protocol.session_new_request(next_rpc_id, state.cwd)

    case send_port_frame(state, frame) do
      :ok ->
        cancel_timer(op.timer)
        timer = Process.send_after(self(), {:op_timeout, next_rpc_id}, op.timeout_ms)

        next_op = %{
          kind: :probe_session_new,
          rpc_id: next_rpc_id,
          from: op.from,
          timer: timer,
          init_result: if(is_map(init_result), do: init_result, else: %{})
        }

        {:noreply, %{state | pending_op: next_op}}

      {:error, reason} ->
        cancel_timer(op.timer)
        GenServer.reply(op.from, {:error, reason})
        {:noreply, %{state | pending_op: nil}}
    end
  end

  # Probe step 2: session/new response -> parse capabilities -> :probed
  defp handle_message(
         {:response, rpc_id, session_result},
         %{pending_op: %{kind: :probe_session_new, rpc_id: rpc_id} = op} = state
       ) do
    cancel_timer(op.timer)

    caps =
      Protocol.parse_capabilities(
        op.init_result,
        if(is_map(session_result), do: session_result, else: %{})
      )

    GenServer.reply(op.from, {:ok, caps})
    {:noreply, %{state | capabilities: caps, phase: :probed, pending_op: nil}}
  end

  # Configure v3 step 1: model set response -> refresh configOptions -> verify & set effort
  defp handle_message(
         {:response, rpc_id, result},
         %{pending_op: %{kind: :config_set_model_v3, rpc_id: rpc_id} = op} = state
       ) do
    cancel_timer(op.timer)
    caps = Protocol.update_capabilities_from_config_options(state.capabilities, result || %{})
    state = %{state | capabilities: caps, pending_op: nil}

    case continue_v3_effort_configuration(state, caps, op.target, op.wire_model, op.from, op.timeout_ms) do
      {:noreply, new_state} ->
        {:noreply, new_state}

      {:ok, active_config, new_state} ->
        GenServer.reply(op.from, {:ok, active_config})
        {:noreply, new_state}

      {:error, reason, new_state} ->
        GenServer.reply(op.from, {:error, reason})
        {:noreply, new_state}
    end
  end

  # Configure v3 step 2: effort set response -> confirm echoed model + effort -> :ready
  defp handle_message(
         {:response, rpc_id, result},
         %{pending_op: %{kind: :config_set_effort_v3, rpc_id: rpc_id} = op} = state
       ) do
    cancel_timer(op.timer)
    caps = Protocol.update_capabilities_from_config_options(state.capabilities, result || %{})
    state = %{state | capabilities: caps, pending_op: nil}

    cond do
      not Protocol.model_matches?(op.target.model, caps.active_model) ->
        mismatch = %Mismatch{
          reason: :model_not_echoed,
          requested_model: op.target.model,
          active_model: caps.active_model,
          requested_effort: op.target.effort,
          active_effort: caps.active_effort,
          available_models: caps.available_models,
          available_efforts: caps.available_efforts,
          protocol_version: :v3,
          message: "Requested model #{op.target.model} was not echoed as active (got #{inspect(caps.active_model)})"
        }

        GenServer.reply(op.from, {:error, {:config_mismatch, mismatch}})
        {:noreply, %{state | phase: :probed, active_config: nil}}

      not Protocol.effort_matches?(op.target.effort, caps.active_effort) ->
        mismatch = %Mismatch{
          reason: :effort_not_echoed,
          requested_model: op.target.model,
          active_model: caps.active_model,
          requested_effort: op.target.effort,
          active_effort: caps.active_effort,
          available_models: caps.available_models,
          available_efforts: caps.available_efforts,
          protocol_version: :v3,
          message: "Requested effort #{op.target.effort} was not echoed as active (got #{inspect(caps.active_effort)})"
        }

        GenServer.reply(op.from, {:error, {:config_mismatch, mismatch}})
        {:noreply, %{state | phase: :probed, active_config: nil}}

      true ->
        active = %ActiveConfig{
          protocol_version: :v3,
          model: op.target.model,
          wire_model: caps.active_model,
          effort: caps.active_effort || op.target.effort,
          effort_config_id: caps.effort_config_id,
          config_options: caps.config_options,
          verified_at: DateTime.utc_now()
        }

        GenServer.reply(op.from, {:ok, active})
        {:noreply, %{state | phase: :ready, active_config: active}}
    end
  end

  # Configure v2: set_model response
  defp handle_message(
         {:response, rpc_id, result},
         %{pending_op: %{kind: :config_set_model_v2, rpc_id: rpc_id} = op} = state
       ) do
    cancel_timer(op.timer)

    echoed_model =
      if is_map(result) do
        Map.get(result, "modelId") || Map.get(result, "currentModelId") || op.wire_model
      else
        op.wire_model
      end

    if Protocol.model_matches?(op.target.model, echoed_model) do
      caps = %{state.capabilities | active_model: echoed_model}

      active = %ActiveConfig{
        protocol_version: :v2,
        model: op.target.model,
        wire_model: echoed_model,
        effort: "default",
        effort_config_id: nil,
        config_options: [],
        verified_at: DateTime.utc_now()
      }

      GenServer.reply(op.from, {:ok, active})
      {:noreply, %{state | capabilities: caps, active_config: active, phase: :ready, pending_op: nil}}
    else
      mismatch = %Mismatch{
        reason: :model_not_echoed,
        requested_model: op.target.model,
        active_model: echoed_model,
        requested_effort: op.target.effort,
        active_effort: "default",
        available_models: state.capabilities.available_models,
        available_efforts: [],
        protocol_version: :v2,
        message: "Requested v2 model #{op.target.model} not echoed (got #{inspect(echoed_model)})"
      }

      GenServer.reply(op.from, {:error, {:config_mismatch, mismatch}})
      {:noreply, %{state | phase: :probed, active_config: nil, pending_op: nil}}
    end
  end

  # Error response for pending probe/configure op
  defp handle_message(
         {:error_response, rpc_id, error_map},
         %{pending_op: %{rpc_id: rpc_id} = op} = state
       ) do
    cancel_timer(op.timer)
    redacted_err = Redactor.redact(error_map)
    next_phase = if state.capabilities, do: :probed, else: :booting
    GenServer.reply(op.from, {:error, {:rpc_error, redacted_err}})
    {:noreply, %{state | pending_op: nil, phase: next_phase, active_config: nil}}
  end

  # Prompt turn success response
  defp handle_message(
         {:response, rpc_id, result},
         %{pending_prompt: %{rpc_id: rpc_id} = pending} = state
       ) do
    cancel_prompt_timers(pending)
    cancel_timer(state.cancel_grace_timer)

    result_map = if is_map(result), do: result, else: %{}
    stop_reason = Map.get(result_map, "stopReason") || Map.get(result_map, "stop_reason") || "end_turn"

    if pending.cancelling or stop_reason in ["cancelled", "canceled"] do
      state = %{state | cancel_grace_timer: nil}
      state = finish_cancelled_turn(state)
      {:noreply, %{state | phase: :ready}}
    else
      streamed = Enum.reverse(pending.texts)
      text = Protocol.extract_prompt_result_text(result_map, streamed)
      structured = Protocol.maybe_decode_structured(text)

      usage =
        Protocol.extract_usage(result_map,
          model: state.active_config && state.active_config.model,
          effort: state.active_config && state.active_config.effort
        ) || pending.usage

      stderr_info = read_redacted_stderr(state.stderr_file, state.spec.max_stderr_bytes)
      duration_ms = max(System.monotonic_time(:millisecond) - pending.started_mono, 0)

      prompt_result = %PromptResult{
        turn_id: pending.turn_id,
        session_id: state.capabilities && state.capabilities.session_id,
        stop_reason: stop_reason,
        text: text,
        structured: structured,
        chunks: Enum.reverse(pending.chunks),
        usage: usage,
        active_config: state.active_config,
        duration_ms: duration_ms,
        stderr_excerpt: if(stderr_info.content == "", do: nil, else: stderr_info.content)
      }

      GenServer.reply(pending.from, {:ok, prompt_result})
      state = reply_cancel_waiters(%{state | pending_prompt: nil, cancel_grace_timer: nil, phase: :ready}, :ok)
      {:noreply, state}
    end
  end

  # Prompt turn JSON-RPC error response (including 429 throttle detection)
  defp handle_message(
         {:error_response, rpc_id, error_map},
         %{pending_prompt: %{rpc_id: rpc_id} = pending} = state
       ) do
    cancel_prompt_timers(pending)
    cancel_timer(state.cancel_grace_timer)
    redacted_err = Redactor.redact(error_map)

    if pending.cancelling do
      state = finish_cancelled_turn(%{state | cancel_grace_timer: nil})
      {:noreply, %{state | phase: :ready}}
    else
      reply =
        case Protocol.rate_limited_error?(error_map) do
          {:throttled, retry_after_ms} ->
            notify_throttle(state.on_throttle, retry_after_ms)
            {:error, {:throttled, retry_after_ms, redacted_err}}

          :not_throttled ->
            {:error, {:rpc_error, redacted_err}}
        end

      GenServer.reply(pending.from, reply)
      state = reply_cancel_waiters(%{state | pending_prompt: nil, cancel_grace_timer: nil, phase: :ready}, :ok)
      {:noreply, state}
    end
  end

  defp handle_message(_other, state) do
    {:noreply, state}
  end

  # ---------------------------------------------------------------------------
  # Pre-Dispatch Configuration Helpers
  # ---------------------------------------------------------------------------

  defp start_configuration(state, %Capabilities{} = caps, %ConfigTarget{} = target, from, timeout_ms) do
    if not is_binary(target.model) or target.model == "" do
      {:error, :invalid_model_target, state}
    else
      case resolve_target_model(target.model, caps) do
        {:error, %Mismatch{} = mismatch} ->
          {:error, {:config_mismatch, mismatch}, %{state | phase: :probed, active_config: nil}}

        {:ok, wire_model} ->
          session_id = caps.session_id || "default"

          cond do
            caps.protocol_version == :v3 and is_binary(caps.model_config_id) ->
              {rpc_id, state} = next_id(state)
              frame = Protocol.set_config_option_request(rpc_id, session_id, caps.model_config_id, wire_model)

              case send_port_frame(state, frame) do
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
                  {:error, reason, state}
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

                {:error, {:config_mismatch, mismatch}, %{state | phase: :probed, active_config: nil}}
              else
                {rpc_id, state} = next_id(state)
                frame = Protocol.set_model_request(rpc_id, session_id, wire_model)

                case send_port_frame(state, frame) do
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
                    {:error, reason, state}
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

              {:error, {:config_mismatch, mismatch}, %{state | phase: :probed, active_config: nil}}
          end
      end
    end
  end

  defp continue_v3_effort_configuration(state, caps, target, wire_model, from, timeout_ms) do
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
          message: "Model #{target.model} not echoed after set_config_option (got #{inspect(caps.active_model)})"
        }

        {:error, {:config_mismatch, mismatch}, %{state | phase: :probed, active_config: nil}}

      not non_default_effort?(target.effort) ->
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

        session_id = caps.session_id || "default"
        {rpc_id, state} = next_id(state)
        frame = Protocol.set_config_option_request(rpc_id, session_id, caps.effort_config_id, wire_effort)

        case send_port_frame(state, frame) do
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
           message: "Requested model #{inspect(requested_model)} is not advertised in #{inspect(available)}"
         }}
    end
  end

  defp non_default_effort?(effort) when effort in [nil, "", "default"], do: false
  defp non_default_effort?(_), do: true

  # ---------------------------------------------------------------------------
  # Process-Group Cleanup, Launch & Helper Functions
  # ---------------------------------------------------------------------------

  defp kill_and_cleanup(%{cleaned_up: true} = state), do: state

  defp kill_and_cleanup(state) do
    state = refresh_pgid(state)

    if is_integer(state.pgid) and state.pgid > 0 and pgid_alive?(state.pgid) do
      _ = kill_cmd(["-TERM", "--", "-#{state.pgid}"])
      wait_until_pgid_dead(state.pgid, state.spec.sigterm_grace_ms)

      if pgid_alive?(state.pgid) do
        _ = kill_cmd(["-KILL", "--", "-#{state.pgid}"])
        wait_until_pgid_dead(state.pgid, 1_500)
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
    if not pgid_alive?(pgid) do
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

  defp refresh_pgid(state) do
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

  defp read_redacted_stderr(stderr_file, max_bytes) when is_binary(stderr_file) do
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

  defp finish_cancelled_turn(state) do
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

  defp fail_pending_callers(state, error_reply) do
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

  defp reply_cancel_waiters(%{cancel_waiters: waiters} = state, reply) do
    Enum.each(Enum.reverse(waiters), fn from ->
      GenServer.reply(from, reply)
    end)

    %{state | cancel_waiters: []}
  end

  defp reset_idle_timer(%{idle_timer: old_timer, idle_ms: idle_ms, rpc_id: rpc_id} = pending) do
    cancel_timer(old_timer)
    new_timer = Process.send_after(self(), {:idle_stream_timeout, rpc_id}, idle_ms)
    %{pending | idle_timer: new_timer}
  end

  defp cancel_prompt_timers(pending) do
    cancel_timer(pending.idle_timer)
    cancel_timer(pending.hard_timer)
  end

  defp cancel_timer(ref) when is_reference(ref) do
    Process.cancel_timer(ref)
    :ok
  end

  defp cancel_timer(_), do: :ok

  defp send_port_frame(%{port: port}, frame) when is_port(port) and is_binary(frame) do
    if Port.command(port, frame) do
      :ok
    else
      {:error, :port_command_failed}
    end
  rescue
    ArgumentError -> {:error, :port_closed}
  end

  defp send_port_frame(_, _), do: {:error, :port_closed}

  defp next_id(%{next_rpc_id: id} = state) do
    {id, %{state | next_rpc_id: id + 1}}
  end

  defp prepare_tmp_dir(%SessionSpec{tmp_dir: custom}) when is_binary(custom) and custom != "" do
    case File.mkdir_p(custom) do
      :ok ->
        _ = File.chmod(custom, 0o700)
        {:ok, custom}

      {:error, reason} ->
        {:error, {:tmp_dir_failed, reason}}
    end
  end

  defp prepare_tmp_dir(_spec) do
    dir =
      Path.join(
        System.tmp_dir!(),
        "beam_acp_#{System.unique_integer([:positive, :monotonic])}"
      )

    case File.mkdir_p(dir) do
      :ok ->
        _ = File.chmod(dir, 0o700)
        {:ok, dir}

      {:error, reason} ->
        {:error, {:tmp_dir_failed, reason}}
    end
  end

  defp prepare_cwd(%SessionSpec{role: role, cwd: cwd}, tmp_dir)
       when role in [:public_research, :planner, :preflight] do
    target =
      if is_binary(cwd) and cwd != "" do
        cwd
      else
        Path.join(tmp_dir, "#{role}_cwd")
      end

    case File.mkdir_p(target) do
      :ok ->
        if role == :public_research and File.exists?(Path.join(target, ".git")) do
          {:error, :public_research_cwd_must_be_isolated}
        else
          {:ok, target}
        end

      {:error, reason} ->
        {:error, {:cwd_prepare_failed, reason}}
    end
  end

  defp prepare_cwd(%SessionSpec{cwd: cwd}, tmp_dir) do
    target = if is_binary(cwd) and cwd != "", do: cwd, else: Path.join(tmp_dir, "session_cwd")

    case File.mkdir_p(target) do
      :ok -> {:ok, target}
      {:error, reason} -> {:error, {:cwd_prepare_failed, reason}}
    end
  end

  defp resolve_target_command(%SessionSpec{executable: exe, args: args})
       when is_binary(exe) and exe != "" do
    resolved =
      if File.exists?(exe) do
        exe
      else
        System.find_executable(exe)
      end

    case resolved do
      path when is_binary(path) -> {:ok, path, args || []}
      nil -> {:error, {:executable_not_found, exe}}
    end
  end

  defp resolve_target_command(%SessionSpec{args: args}) do
    exe =
      Application.get_env(:beam, :kiro_executable) ||
        System.find_executable("kiro-cli") ||
        System.find_executable("kiro")

    case exe do
      path when is_binary(path) ->
        default_args = args || ["acp", "--agent-engine=v3"]
        {:ok, path, default_args}

      nil ->
        {:error, :kiro_not_installed}
    end
  end

  defp priv_pgroup_path do
    case :code.priv_dir(:beam) do
      dir when is_list(dir) -> Path.join([List.to_string(dir), "bin", "pgroup_exec"])
      _ -> nil
    end
  end

  defp priv_c_src_path do
    candidates =
      [
        case :code.priv_dir(:beam) do
          dir when is_list(dir) -> Path.join([List.to_string(dir), "c_src", "pgroup_exec.c"])
          _ -> nil
        end,
        Path.expand("priv/c_src/pgroup_exec.c")
      ]
      |> Enum.filter(&(is_binary(&1) and File.regular?(&1)))

    List.first(candidates)
  end

  defp compile_pgroup_exec_fallback(tmp_dir) do
    case priv_c_src_path() do
      nil ->
        {:error, :c_src_missing}

      c_src ->
        out_bin = Path.join(tmp_dir, "pgroup_exec")

        compilers =
          [
            {System.find_executable("cc"), ["-O2", "-Wall", "-Wextra", "-o", out_bin, c_src]},
            {@macos_clt_cc,
             ["-O2", "-Wall", "-Wextra", "-isysroot", @macos_clt_sdk, "-o", out_bin, c_src]}
          ]
          |> Enum.filter(fn {cc, _args} -> is_binary(cc) and File.exists?(cc) end)

        Enum.find_value(compilers, {:error, :compile_failed}, fn {cc, args} ->
          try do
            case System.cmd(cc, args, stderr_to_stdout: true) do
              {_, 0} ->
                _ = File.chmod(out_bin, 0o700)
                {:ok, out_bin}

              _ ->
                nil
            end
          rescue
            _ -> nil
          end
        end)
    end
  end

  defp write_posix_wrapper_fallback(tmp_dir) do
    wrapper = Path.join(tmp_dir, "pgroup_exec_fallback.sh")

    script = """
    #!/bin/sh
    pgid_file="$1"
    stderr_file="$2"
    shift 4
    exec 2>"$stderr_file"
    if command -v perl >/dev/null 2>&1; then
      exec perl -MPOSIX -e '
        my ($pf, @cmd) = @ARGV;
        POSIX::setpgid(0, 0);
        open(my $fh, ">", $pf) or exit 126;
        print $fh POSIX::getpgrp() . "\\n";
        close($fh);
        exec @cmd or exit 127;
      ' "$pgid_file" "$@"
    else
      printf '%s\\n' "$$" > "$pgid_file"
      exec "$@"
    fi
    """

    with :ok <- File.write(wrapper, script),
         :ok <- File.chmod(wrapper, 0o700) do
      {:ok, wrapper}
    end
  end

  defp executable_file?(path) do
    case File.stat(path) do
      {:ok, %File.Stat{type: :regular, mode: mode}} -> Bitwise.band(mode, 0o111) != 0
      _ -> false
    end
  end

  defp sensitive_env_key?(key) when is_binary(key) do
    Regex.match?(@sensitive_env_regex, key)
  end

  defp kill_cmd(args) do
    kill_exe = if File.exists?(@kill_bin), do: @kill_bin, else: System.find_executable("kill") || "kill"
    System.cmd(kill_exe, args, stderr_to_stdout: true)
  rescue
    _ -> {"", 1}
  end

  defp call_safe(pid, message, timeout) do
    GenServer.call(pid, message, timeout)
  catch
    :exit, {:noproc, _} -> {:error, :session_closed}
    :exit, {:normal, _} -> {:error, :session_closed}
    :exit, {:shutdown, _} -> {:error, :session_closed}
    :exit, {:timeout, _} -> {:error, :call_timeout}
  end

  defp notify_throttle(cb, retry_after_ms) when is_function(cb, 1) do
    try do
      cb.({:throttled, retry_after_ms})
    rescue
      _ -> :ok
    end
  end

  defp notify_throttle(_, _), do: :ok

  defp generate_turn_id do
    "turn_" <> (:crypto.strong_rand_bytes(8) |> Base.encode16(case: :lower))
  end
end
