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
  alias Beam.ACP.Client.SessionSpec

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
    :caller_monitor_ref,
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
  defdelegate start_link(spec, opts \\ []), to: Beam.ACP.KiroPort.Session

  @impl Beam.ACP.Client
  defdelegate start_session(spec, opts \\ []), to: Beam.ACP.KiroPort.Session

  @impl Beam.ACP.Client
  defdelegate probe_capabilities(pid, timeout_ms \\ 15000), to: Beam.ACP.KiroPort.Session

  @impl Beam.ACP.Client
  defdelegate configure_session(pid, target, timeout_ms \\ 10000), to: Beam.ACP.KiroPort.Session

  @impl Beam.ACP.Client
  defdelegate send_prompt(pid, request, opts \\ []), to: Beam.ACP.KiroPort.Session

  @impl Beam.ACP.Client
  defdelegate cancel_turn(pid, turn_id, opts \\ []), to: Beam.ACP.KiroPort.Session

  @impl Beam.ACP.Client
  defdelegate stop_session(pid, reason \\ :normal), to: Beam.ACP.KiroPort.Session

  @doc """
  Returns the OS process group ID (PGID) of the spawned ACP session.
  """
  @spec pgid(pid()) :: {:ok, pos_integer()} | {:error, term()}
  defdelegate pgid(pid), to: Beam.ACP.KiroPort.Session

  @doc """
  Returns the current lifecycle phase (`:booting | :probed | :configuring | :ready | :in_turn | :closing`).
  """
  @spec state_name(pid()) :: atom()
  defdelegate state_name(pid), to: Beam.ACP.KiroPort.Session

  @doc """
  Reads the bounded, redacted `acp_stderr.log` content for this session.
  """
  @spec stderr_log(pid()) ::
          {:ok, %{content: String.t(), was_truncated: boolean(), byte_size: non_neg_integer()}}
          | {:error, term()}
  defdelegate stderr_log(pid), to: Beam.ACP.KiroPort.Session

  @doc """
  Checks whether any process remains alive in OS process group `-pgid` via
  `kill -0 -- -<pgid>`. Returns `false` when `ESRCH` (zero surviving processes).
  """
  @spec pgid_alive?(pos_integer()) :: boolean()
  defdelegate pgid_alive?(pgid), to: Beam.ACP.KiroPort.Session

  @doc """
  Checks whether a single OS PID is still alive via `kill -0 <pid>`.
  """
  @spec pid_alive?(pos_integer()) :: boolean()
  defdelegate pid_alive?(os_pid), to: Beam.ACP.KiroPort.Session

  @doc """
  Builds the sanitized Erlang Port `env` list that unsets project, connector,
  operator, and Git push secrets while keeping non-secret runtime vars.
  """
  @spec sanitized_env([{String.t(), String.t()}]) :: [{charlist(), charlist() | false}]
  defdelegate sanitized_env(extra_env \\ []), to: Beam.ACP.KiroPort.Session

  @doc """
  Builds a scrubbed `System.cmd/3` `env` list that explicitly unsets all
  parent credentials, proxies, and Git config overrides via `{key, nil}`.
  """
  @spec scrubbed_cmd_env([{String.t(), String.t()}]) :: [{String.t(), String.t() | nil}]
  defdelegate scrubbed_cmd_env(extra_env \\ []), to: Beam.ACP.KiroPort.Session

  @doc """
  Resolves the `pgroup_exec` launcher binary, compiling on demand or creating a
  POSIX wrapper fallback inside `tmp_dir` if the precompiled binary is missing.
  """
  @spec resolve_pgroup_launcher(String.t()) :: {:ok, String.t()} | {:error, term()}
  defdelegate resolve_pgroup_launcher(tmp_dir), to: Beam.ACP.KiroPort.Session

  @impl true
  defdelegate init(init_arg), to: Beam.ACP.KiroPort.Session

  @impl true
  defdelegate handle_call(request, from, state), to: Beam.ACP.KiroPort.Session

  @impl true
  defdelegate handle_info(message, state), to: Beam.ACP.KiroPort.Transport

  @impl true
  defdelegate terminate(reason, state), to: Beam.ACP.KiroPort.Transport

  @doc false
  defdelegate sensitive_env_key?(key), to: Beam.ACP.KiroPort.Launcher
end
