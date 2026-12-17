defmodule Beam.Sandbox.Runner do
  @moduledoc """
  Fail-closed sandbox runner behaviour, data structures, and configured adapter
  dispatch.

  Every runner implementation MUST uphold the core safety invariants:
  - Offline by default (`--unshare-net`, zero external network reachability).
  - Read-only pinned source/deps/fixtures and disposable writable workspace.
  - Hard CPU, memory, PID, wall-clock, and output byte bounds.
  - Zero host fallback when Linux isolation is unavailable.
  - Docker is explicitly excluded.
  - Verified cleanup of temporary directories and process groups/cgroups.
  """

  defmodule RunSpec do
    @moduledoc """
    Normalized specification for a single offline sandbox check execution.
    """

    @type fixture_mount :: %{
            required(:host_path) => String.t(),
            required(:mount_as) => String.t(),
            optional(:sha256) => String.t() | nil
          }

    @type limits :: %{
            optional(:wall_timeout_sec) => pos_integer(),
            optional(:cpu_millicores) => pos_integer(),
            optional(:memory_mb) => pos_integer(),
            optional(:max_pids) => pos_integer(),
            optional(:max_output_bytes) => pos_integer()
          }

    @type t :: %__MODULE__{
            execution_id: String.t() | nil,
            run_id: String.t() | nil,
            task_id: String.t() | nil,
            attempt_id: String.t() | nil,
            check_name: String.t() | nil,
            command: {String.t(), [String.t()]} | [String.t()] | nil,
            profile: String.t(),
            commit_sha: String.t() | nil,
            source_path: String.t() | nil,
            deps_path: String.t() | nil,
            fixtures: [fixture_mount()],
            working_dir: String.t(),
            env: [{String.t(), String.t()}] | map(),
            limits: limits(),
            network: :none,
            inputs_digest: String.t() | nil,
            check_digest: String.t() | nil,
            environment_digest: String.t() | nil,
            policy_version: pos_integer(),
            metadata: map()
          }

    defstruct execution_id: nil,
              run_id: nil,
              task_id: nil,
              attempt_id: nil,
              check_name: nil,
              command: nil,
              profile: "ex_sandbox_bwrap_offline",
              commit_sha: nil,
              source_path: nil,
              deps_path: nil,
              fixtures: [],
              working_dir: "/work/source",
              env: [],
              limits: %{
                wall_timeout_sec: 120,
                cpu_millicores: 2_000,
                memory_mb: 2_048,
                max_pids: 256,
                max_output_bytes: 262_144
              },
              network: :none,
              inputs_digest: nil,
              check_digest: nil,
              environment_digest: nil,
              policy_version: 1,
              metadata: %{}
  end

  defmodule CapabilityReport do
    @moduledoc """
    Honest runtime capability report produced by a sandbox runner before launch.
    """

    @type status :: :ok | :blocked | :unavailable | :fake_runner

    @type t :: %__MODULE__{
            runner: module(),
            available?: boolean(),
            status: status(),
            profile: String.t(),
            host_os: String.t(),
            host_fallback_allowed: false,
            docker_excluded: true,
            bwrap_version: String.t() | nil,
            ex_sandbox_version: String.t() | nil,
            hardening_tier: String.t() | nil,
            userns_ok: boolean(),
            netns_ok: boolean(),
            cgroup_v2_ok: boolean(),
            ex_sandbox_capabilities: [map()],
            environment_digest: String.t(),
            reason: term(),
            message: String.t(),
            checked_at: DateTime.t()
          }

    defstruct runner: nil,
              available?: false,
              status: :blocked,
              profile: "ex_sandbox_bwrap_offline",
              host_os: "unknown",
              host_fallback_allowed: false,
              docker_excluded: true,
              bwrap_version: nil,
              ex_sandbox_version: nil,
              hardening_tier: nil,
              userns_ok: false,
              netns_ok: false,
              cgroup_v2_ok: false,
              ex_sandbox_capabilities: [],
              environment_digest: nil,
              reason: nil,
              message: "",
              checked_at: nil
  end

  defmodule CleanupReceipt do
    @moduledoc """
    Verified receipt confirming ephemeral directories and OS process groups /
    cgroups were destroyed after execution, cancellation, or timeout.
    """

    @type t :: %__MODULE__{
            execution_id: String.t(),
            cleaned?: boolean(),
            work_dir: String.t() | nil,
            work_dir_removed?: boolean(),
            processes_terminated?: boolean(),
            remaining_pids: [integer()],
            cgroup_cleaned?: boolean(),
            reason: term(),
            verified_at: DateTime.t()
          }

    defstruct execution_id: nil,
              cleaned?: false,
              work_dir: nil,
              work_dir_removed?: false,
              processes_terminated?: false,
              remaining_pids: [],
              cgroup_cleaned?: false,
              reason: nil,
              verified_at: nil
  end

  defmodule RunResult do
    @moduledoc """
    Bounded, redacted result of a single sandbox check execution.
    """

    @type status :: :passed | :failed | :timed_out | :cancelled | :error | :blocked

    @type t :: %__MODULE__{
            execution_id: String.t(),
            status: status(),
            exit_code: integer() | nil,
            stdout: String.t(),
            stderr: String.t(),
            stdout_truncated: boolean(),
            stderr_truncated: boolean(),
            duration_ms: non_neg_integer(),
            cleanup_receipt: CleanupReceipt.t() | nil,
            reason: term(),
            runner: module() | nil,
            profile: String.t(),
            environment_digest: String.t() | nil,
            started_at: DateTime.t() | nil,
            finished_at: DateTime.t() | nil,
            metadata: map()
          }

    defstruct execution_id: nil,
              status: :error,
              exit_code: nil,
              stdout: "",
              stderr: "",
              stdout_truncated: false,
              stderr_truncated: false,
              duration_ms: 0,
              cleanup_receipt: nil,
              reason: nil,
              runner: nil,
              profile: "ex_sandbox_bwrap_offline",
              environment_digest: nil,
              started_at: nil,
              finished_at: nil,
              metadata: %{}
  end

  @callback capabilities(opts :: keyword()) ::
              {:ok, CapabilityReport.t()} | {:error, term()}

  @callback run_check(spec :: RunSpec.t(), opts :: keyword()) ::
              {:ok, RunResult.t()} | {:error, term()}

  @callback cancel(execution_id :: String.t(), opts :: keyword()) ::
              :ok | {:error, term()}

  @callback verify_cleanup(execution_id :: String.t(), opts :: keyword()) ::
              {:ok, CleanupReceipt.t()} | {:error, term()}

  @callback preflight(opts :: keyword()) ::
              {:ok, map()} | {:error, term()}

  @optional_callbacks preflight: 1

  @doc """
  Resolves the configured sandbox runner adapter. Defaults fail-closed to
  `Beam.Sandbox.Runners.BlockedLocal`.
  """
  @spec adapter(keyword()) :: module()
  def adapter(opts \\ []) do
    Keyword.get(opts, :runner) ||
      Keyword.get(opts, :adapter) ||
      Application.get_env(:beam, __MODULE__, [])[:adapter] ||
      Application.get_env(:beam, :sandbox_runner) ||
      Beam.Sandbox.Runners.BlockedLocal
  end

  @doc """
  Queries host/worker isolation capabilities from the configured runner.
  """
  @spec capabilities(keyword()) :: {:ok, CapabilityReport.t()} | {:error, term()}
  def capabilities(opts \\ []) do
    adapter(opts).capabilities(opts)
  end

  @doc """
  Runs a `Beam.Preflight`-compatible preflight check on the configured runner.
  """
  @spec preflight(keyword()) :: {:ok, map()} | {:error, term()}
  def preflight(opts \\ []) do
    mod = adapter(opts)

    if Code.ensure_loaded?(mod) and function_exported?(mod, :preflight, 1) do
      mod.preflight(opts)
    else
      case mod.capabilities(opts) do
        {:ok, %CapabilityReport{available?: true} = report} ->
          {:ok, Map.from_struct(report)}

        {:ok, %CapabilityReport{available?: false, reason: reason}} ->
          {:error, reason || :linux_isolation_unavailable}

        {:error, reason} ->
          {:error, reason}
      end
    end
  end

  @doc """
  Executes a sandboxed check via the configured runner.
  """
  @spec run_check(RunSpec.t(), keyword()) :: {:ok, RunResult.t()} | {:error, term()}
  def run_check(%RunSpec{} = spec, opts \\ []) do
    adapter(opts).run_check(spec, opts)
  end

  @doc """
  Cancels an active sandbox execution by `execution_id`.
  """
  @spec cancel(String.t(), keyword()) :: :ok | {:error, term()}
  def cancel(execution_id, opts \\ []) when is_binary(execution_id) do
    adapter(opts).cancel(execution_id, opts)
  end

  @doc """
  Verifies that temporary directories and processes for `execution_id` have been
  completely cleaned up.
  """
  @spec verify_cleanup(String.t(), keyword()) :: {:ok, CleanupReceipt.t()} | {:error, term()}
  def verify_cleanup(execution_id, opts \\ []) when is_binary(execution_id) do
    adapter(opts).verify_cleanup(execution_id, opts)
  end
end
