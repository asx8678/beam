defmodule Beam.ACP.UsageReport do
  @moduledoc """
  Normalized model/token/credit usage metadata extracted from Kiro ACP v2
  (`_kiro.dev/metadata`) or v3 (`session/prompt` usage/meta blocks).
  """

  defstruct [
    :model,
    :effort,
    :input_tokens,
    :output_tokens,
    :reported_credits,
    :reported_credits_micros,
    :provider_usage_id,
    metering_status: :unavailable
  ]

  @type metering_status :: :reported | :pending | :unavailable

  @type t :: %__MODULE__{
          model: String.t() | nil,
          effort: String.t() | nil,
          input_tokens: non_neg_integer() | nil,
          output_tokens: non_neg_integer() | nil,
          reported_credits: number() | nil,
          reported_credits_micros: non_neg_integer() | nil,
          provider_usage_id: String.t() | nil,
          metering_status: metering_status()
        }
end

defmodule Beam.ACP.Client.SessionSpec do
  @moduledoc """
  Specification for launching an isolated ACP session.
  """

  @default_max_line_bytes 2 * 1024 * 1024
  @default_max_stderr_bytes 256 * 1024

  defstruct [
    :session_id,
    :run_id,
    :task_id,
    :attempt_id,
    :cwd,
    :tmp_dir,
    :executable,
    :args,
    role: :investigate,
    env: [],
    client_capabilities: nil,
    allow_workspace_write: false,
    max_line_bytes: @default_max_line_bytes,
    max_stderr_bytes: @default_max_stderr_bytes,
    initialize_timeout_ms: 15_000,
    configure_timeout_ms: 10_000,
    idle_stream_timeout_ms: 60_000,
    turn_hard_timeout_ms: 300_000,
    cancel_grace_ms: 3_000,
    sigterm_grace_ms: 2_000,
    metadata: %{}
  ]

  @type role :: :planner | :investigate | :public_research | :edit | :reviewer | :preflight

  @type t :: %__MODULE__{
          session_id: String.t() | nil,
          run_id: String.t() | nil,
          task_id: String.t() | nil,
          attempt_id: String.t() | nil,
          cwd: String.t() | nil,
          tmp_dir: String.t() | nil,
          executable: String.t() | nil,
          args: [String.t()] | nil,
          role: role(),
          env: [{String.t(), String.t()}],
          client_capabilities: map() | nil,
          allow_workspace_write: boolean(),
          max_line_bytes: pos_integer(),
          max_stderr_bytes: pos_integer(),
          initialize_timeout_ms: pos_integer(),
          configure_timeout_ms: pos_integer(),
          idle_stream_timeout_ms: pos_integer(),
          turn_hard_timeout_ms: pos_integer(),
          cancel_grace_ms: pos_integer(),
          sigterm_grace_ms: pos_integer(),
          metadata: map()
        }
end

defmodule Beam.ACP.Client.Capabilities do
  @moduledoc """
  Normalized Kiro ACP v2/v3 capabilities discovered from `initialize` and `session/new`.
  """

  defstruct [
    :agent_name,
    :agent_version,
    :session_id,
    :model_config_id,
    :effort_config_id,
    :active_model,
    :active_effort,
    protocol_version: :unknown,
    extension_methods: [],
    supports_set_model: false,
    supports_config_options: false,
    available_models: [],
    available_efforts: [],
    efforts_by_model: %{},
    config_options: [],
    raw_agent_capabilities: %{}
  ]

  @type protocol_version :: :v2 | :v3 | :unknown

  @type t :: %__MODULE__{
          agent_name: String.t() | nil,
          agent_version: String.t() | nil,
          session_id: String.t() | nil,
          model_config_id: String.t() | nil,
          effort_config_id: String.t() | nil,
          active_model: String.t() | nil,
          active_effort: String.t() | nil,
          protocol_version: protocol_version(),
          extension_methods: [String.t()],
          supports_set_model: boolean(),
          supports_config_options: boolean(),
          available_models: [String.t()],
          available_efforts: [String.t()],
          efforts_by_model: %{optional(String.t()) => [String.t()]},
          config_options: [map()],
          raw_agent_capabilities: map()
        }
end

defmodule Beam.ACP.Client.ConfigTarget do
  @moduledoc """
  Desired model and reasoning-effort target verified before prompt dispatch.
  """

  defstruct [
    :model,
    effort: "default",
    extra_options: %{}
  ]

  @type t :: %__MODULE__{
          model: String.t() | nil,
          effort: String.t() | nil,
          extra_options: map()
        }
end

defmodule Beam.ACP.Client.ActiveConfig do
  @moduledoc """
  Verified active session model and effort echoed back by the ACP peer.
  """

  defstruct [
    :protocol_version,
    :model,
    :wire_model,
    :effort,
    :effort_config_id,
    :verified_at,
    config_options: []
  ]

  @type t :: %__MODULE__{
          protocol_version: :v2 | :v3,
          model: String.t(),
          wire_model: String.t() | nil,
          effort: String.t(),
          effort_config_id: String.t() | nil,
          verified_at: DateTime.t() | nil,
          config_options: [map()]
        }
end

defmodule Beam.ACP.Client.Mismatch do
  @moduledoc """
  Structured error payload returned when pre-dispatch model/effort verification
  fails before sending `session/prompt`.
  """

  defstruct [
    :reason,
    :requested_model,
    :active_model,
    :requested_effort,
    :active_effort,
    :message,
    available_models: [],
    available_efforts: [],
    protocol_version: :unknown
  ]

  @type t :: %__MODULE__{
          reason: atom(),
          requested_model: String.t() | nil,
          active_model: String.t() | nil,
          requested_effort: String.t() | nil,
          active_effort: String.t() | nil,
          message: String.t() | nil,
          available_models: [String.t()],
          available_efforts: [String.t()],
          protocol_version: :v2 | :v3 | :unknown
        }
end

defmodule Beam.ACP.Client.PromptRequest do
  @moduledoc """
  Prompt dispatch payload sent to a verified ACP session.
  """

  defstruct [
    :turn_id,
    :prompt,
    :system_context,
    :brief_sha256,
    :stream_callback,
    :idle_timeout_ms,
    :hard_timeout_ms,
    metadata: %{}
  ]

  @type t :: %__MODULE__{
          turn_id: String.t() | nil,
          prompt: String.t(),
          system_context: String.t() | nil,
          brief_sha256: String.t() | nil,
          stream_callback: (map() -> any()) | nil,
          idle_timeout_ms: pos_integer() | nil,
          hard_timeout_ms: pos_integer() | nil,
          metadata: map()
        }
end

defmodule Beam.ACP.Client.PromptResult do
  @moduledoc """
  Structured result returned from an ACP `session/prompt` turn.
  """

  alias Beam.ACP.Client.ActiveConfig
  alias Beam.ACP.UsageReport

  defstruct [
    :turn_id,
    :session_id,
    :acp_session_id,
    :structured,
    :usage,
    :active_config,
    :stderr_excerpt,
    stop_reason: "end_turn",
    text: "",
    chunks: [],
    duration_ms: 0
  ]

  @type t :: %__MODULE__{
          turn_id: String.t() | nil,
          session_id: String.t() | nil,
          structured: map() | nil,
          usage: UsageReport.t() | nil,
          active_config: ActiveConfig.t() | nil,
          stderr_excerpt: String.t() | nil,
          stop_reason: String.t() | atom(),
          text: String.t(),
          chunks: [map()],
          duration_ms: non_neg_integer()
        }
end

defmodule Beam.ACP.Client do
  @moduledoc """
  Behaviour and configured adapter dispatcher for Kiro ACP sessions.

  Adapters (`Beam.ACP.KiroPort` and `Beam.ACP.FakePeer`) enforce
  pre-dispatch capability and active model/effort verification before any
  `session/prompt` is sent.
  """

  alias Beam.ACP.Tracker
  alias Beam.ACP.Client.{
    ActiveConfig,
    Capabilities,
    ConfigTarget,
    Mismatch,
    PromptRequest,
    PromptResult,
    SessionSpec
  }

  @callback start_session(SessionSpec.t(), keyword()) ::
              {:ok, pid(), Capabilities.t()} | {:error, term()}

  @callback probe_capabilities(pid(), pos_integer()) ::
              {:ok, Capabilities.t()} | {:error, term()}

  @callback configure_session(pid(), ConfigTarget.t(), pos_integer()) ::
              {:ok, ActiveConfig.t()} | {:error, {:config_mismatch, Mismatch.t()} | term()}

  @callback send_prompt(pid(), PromptRequest.t(), keyword()) ::
              {:ok, PromptResult.t()} | {:error, term()}

  @callback cancel_turn(pid(), String.t(), keyword()) :: :ok | {:error, term()}

  @callback stop_session(pid(), term()) :: :ok

  @doc """
  Resolves the configured ACP client adapter module.

  Precedence:
  1. `opts[:adapter]`
  2. `Application.get_env(:beam, Beam.ACP.Client)[:adapter]`
  3. `Application.get_env(:beam, :acp_client, Beam.ACP.KiroPort)`
  """
  @spec adapter(keyword()) :: module()
  def adapter(opts \\ []) when is_list(opts) do
    Keyword.get(opts, :adapter) ||
      Application.get_env(:beam, __MODULE__, [])[:adapter] ||
      Application.get_env(:beam, :acp_client, Beam.ACP.KiroPort)
  end

  @spec start_session(SessionSpec.t(), keyword()) ::
          {:ok, pid(), Capabilities.t()} | {:error, term()}
  def start_session(%SessionSpec{} = spec, opts \\ []) do
    Tracker.launch(spec, adapter(opts), opts)
  end

  @spec probe_capabilities(pid(), pos_integer(), keyword()) ::
          {:ok, Capabilities.t()} | {:error, term()}
  def probe_capabilities(pid, timeout_ms \\ 15_000, opts \\ []) when is_pid(pid) do
    adapter(opts).probe_capabilities(pid, timeout_ms)
  end

  @spec configure_session(pid(), ConfigTarget.t(), pos_integer(), keyword()) ::
          {:ok, ActiveConfig.t()} | {:error, {:config_mismatch, Mismatch.t()} | term()}
  def configure_session(pid, %ConfigTarget{} = target, timeout_ms \\ 10_000, opts \\ [])
      when is_pid(pid) do
    Tracker.update(pid, "configuring", "Verifying model and effort", %{requested_effort: target.effort})
    result = adapter(opts).configure_session(pid, target, timeout_ms)
    case result do
      {:ok, cfg} -> Tracker.update(pid, "ready", "Model verified", %{model_id: cfg.model, verified_effort: cfg.effort})
      {:error, _} -> Tracker.update(pid, "blocked", "Configuration not verified")
    end
    result
  end

  @spec send_prompt(pid(), PromptRequest.t(), keyword()) ::
          {:ok, PromptResult.t()} | {:error, term()}
  def send_prompt(pid, %PromptRequest{} = request, opts \\ []) when is_pid(pid) do
    Tracker.update(pid, "running", "Working on assignment")
    id = Tracker.id(pid)
    case adapter(opts).send_prompt(pid, Tracker.observe(pid, request), opts) do
      {:ok, %PromptResult{} = result} ->
        Tracker.update(pid, "returned", "Response received")
        {:ok, %{result | acp_session_id: id}}
      {:error, reason} = error ->
        Tracker.failed(pid, reason)
        error
    end
  end

  @spec cancel_turn(pid(), String.t(), keyword()) :: :ok | {:error, term()}
  def cancel_turn(pid, turn_id, opts \\ []) when is_pid(pid) and is_binary(turn_id) do
    Tracker.update(pid, "cancelling", "Cancellation requested")
    adapter(opts).cancel_turn(pid, turn_id, opts)
  end

  @spec stop_session(pid(), term(), keyword()) :: :ok
  def stop_session(pid, reason \\ :normal, opts \\ []) when is_pid(pid) do
    Tracker.stop(pid, reason)
    adapter(opts).stop_session(pid, reason)
  end
end
