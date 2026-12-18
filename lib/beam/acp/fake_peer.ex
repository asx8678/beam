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
  alias Beam.ACP.Client.SessionSpec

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
  defdelegate register_scenario(key \\ self(), scenario), to: Beam.ACP.FakePeer.Session

  @doc """
  Removes a previously registered scenario key.
  """
  @spec clear_scenario(term()) :: :ok
  defdelegate clear_scenario(key \\ self()), to: Beam.ACP.FakePeer.Session

  @doc """
  Looks up a scenario by key.
  """
  @spec get_scenario(term()) :: map() | nil
  defdelegate get_scenario(key), to: Beam.ACP.FakePeer.Session

  @spec start_link(SessionSpec.t(), keyword()) :: GenServer.on_start()
  defdelegate start_link(spec, opts \\ []), to: Beam.ACP.FakePeer.Session

  @impl Beam.ACP.Client
  defdelegate start_session(spec, opts \\ []), to: Beam.ACP.FakePeer.Session

  @impl Beam.ACP.Client
  defdelegate probe_capabilities(pid, timeout_ms \\ 15000), to: Beam.ACP.FakePeer.Session

  @impl Beam.ACP.Client
  defdelegate configure_session(pid, target, timeout_ms \\ 10000), to: Beam.ACP.FakePeer.Session

  @impl Beam.ACP.Client
  defdelegate send_prompt(pid, request, opts \\ []), to: Beam.ACP.FakePeer.Session

  @impl Beam.ACP.Client
  defdelegate cancel_turn(pid, turn_id, opts \\ []), to: Beam.ACP.FakePeer.Session

  @impl Beam.ACP.Client
  defdelegate stop_session(pid, reason \\ :normal), to: Beam.ACP.FakePeer.Session

  @doc """
  Returns the chronological list of operations recorded on this FakePeer session.
  """
  @spec history(pid()) :: [tuple()]
  defdelegate history(pid), to: Beam.ACP.FakePeer.Session

  @doc """
  Returns the number of `session/prompt` calls actually dispatched to this peer.
  Useful for asserting `prompt_dispatch_count == 0` on pre-dispatch mismatches.
  """
  @spec prompt_dispatch_count(pid()) :: non_neg_integer()
  defdelegate prompt_dispatch_count(pid), to: Beam.ACP.FakePeer.Session

  @doc """
  Returns the current lifecycle phase of the FakePeer session.
  """
  @spec state_name(pid()) :: atom()
  defdelegate state_name(pid), to: Beam.ACP.FakePeer.Session

  @doc """
  Enqueues an additional scripted response onto a running FakePeer session.
  """
  @spec enqueue_response(pid(), term()) :: :ok
  defdelegate enqueue_response(pid, response), to: Beam.ACP.FakePeer.Session

  @impl true
  defdelegate init(init_arg), to: Beam.ACP.FakePeer.Session

  @impl true
  defdelegate handle_call(request, from, state), to: Beam.ACP.FakePeer.Session

  @impl true
  defdelegate handle_info(message, state), to: Beam.ACP.FakePeer.Session
end
