defmodule Beam.Sandbox.LinuxBackend do
  @moduledoc """
  Fail-closed Linux execution backend composing:
  - Bubblewrap (`bwrap`) with `--unshare-all`, `--unshare-net`,
    `--die-with-parent`, `--new-session`, `--clearenv`, read-only source/deps/
    fixtures bind mounts, and a disposable `0700` writable workspace.
  - cgroup v2 resource enforcement via `systemd-run --user --scope` (or
    `systemd-run --scope`) setting `MemoryMax`, `MemorySwapMax=0`, `CPUQuota`,
    `TasksMax`, and `KillMode=control-group` BEFORE the first instruction.
  - Verified public `ex_sandbox 1.6.0` APIs ONLY (`ExSandbox.capabilities/0`,
    `ExSandbox.Capability`, `ExSandbox.Hardening.tier/0`, `ExSandbox.Sandbox`,
    `ExSandbox.Egress.Allowlist.parse/2`, `ExSandbox.Egress.HostAliases.detect/0`,
    `ExSandbox.Telemetry.hardening_verified/4` and
    `ExSandbox.Telemetry.capability_unavailable/3`).

  Safety invariants:
  - **Docker is explicitly excluded** — Docker mechanisms are never invoked and
    any Docker configuration is refused with `{:error, :docker_explicitly_excluded}`.
  - **Partial confinement is refused** — if the host is not Linux, or if
    `bwrap`, unprivileged userns, offline netns (`--unshare-net`), cgroups v2,
    or required `ExSandbox` host capabilities fail preflight, execution is
    unconditionally refused.
  - **Bounded, redacted output** — stdout and stderr pass through
    `Beam.Redactor.redact_and_truncate/2`.
  - **Confirmed cleanup** — after completion, cancellation, or timeout, the
    cgroup scope is killed, the ephemeral directory is removed, and
    `verify_cleanup/2` confirms zero remaining processes and deleted workspace.
  """

  alias Beam.Sandbox.Runner.CapabilityReport
  alias Beam.Sandbox.Runner.CleanupReceipt
  alias Beam.Sandbox.Runner.RunResult
  alias Beam.Sandbox.Runner.RunSpec

  @doc """
  Probes the Linux host for all required isolation primitives (`bwrap`,
  unprivileged namespaces, offline `--unshare-net`, cgroup v2 `systemd-run`
  scope, and public `ExSandbox` capabilities/hardening tier).

  Refuses partial confinement: `available?` is `true` ONLY when EVERY required
  isolation layer passes.
  """
  @spec capabilities(keyword()) :: {:ok, CapabilityReport.t()}
  defdelegate capabilities(opts \\ []), to: Beam.Sandbox.LinuxBackend.Execution

  @doc """
  `Beam.Preflight`-compatible preflight entry point.
  """
  @spec preflight(keyword()) :: {:ok, map()} | {:error, term()}
  defdelegate preflight(opts \\ []), to: Beam.Sandbox.LinuxBackend.Execution

  @doc """
  Ensures the named `:beam_linux_backend_runs` ETS table exists.

  MUST be called from a long-lived supervised process (such as
  `Beam.Sandbox.Manager.init/1`) so ephemeral runner processes never own the
  table and destroy tracking records on exit/kill.
  """
  @spec ensure_table() :: :ets.tid() | atom()
  defdelegate ensure_table(), to: Beam.Sandbox.LinuxBackend.Execution

  @doc """
  Validates an `execution_id` strictly against `\\A[A-Za-z0-9][A-Za-z0-9_-]{0,127}\\z`
  so `.` and `..` path traversal segments are unconditionally forbidden.
  """
  @spec valid_execution_id?(term()) :: boolean()
  defdelegate valid_execution_id?(id), to: Beam.Sandbox.LinuxBackend.Execution

  @doc """
  Builds the Bubblewrap (`bwrap`) argv list for an offline, read-only-inputs,
  disposable-workspace sandbox execution.
  """
  @spec build_bwrap_args(RunSpec.t(), map(), keyword()) :: {:ok, [String.t()]} | {:error, term()}
  defdelegate build_bwrap_args(spec, paths, opts \\ []), to: Beam.Sandbox.LinuxBackend.Execution

  @doc """
  Builds the `systemd-run` cgroup v2 scope wrapper argv applied BEFORE the
  first instruction of `bwrap`.
  """
  @spec build_systemd_run_args(String.t(), map(), String.t(), [String.t()], :user | :system) ::
          [String.t()]
  defdelegate build_systemd_run_args(
                scope_unit,
                limits,
                bwrap_bin,
                bwrap_args,
                scope_mode \\ :user
              ),
              to: Beam.Sandbox.LinuxBackend.Execution

  @doc """
  Builds the complete `systemd-run` + `bwrap` execution command envelope.
  """
  @spec build_execution_command(RunSpec.t(), map(), keyword()) ::
          {:ok,
           %{
             cmd: String.t(),
             args: [String.t()],
             scope_unit: String.t(),
             scope_mode: :user | :system,
             work_dir: String.t()
           }}
          | {:error, term()}
  defdelegate build_execution_command(spec, paths, opts \\ []),
    to: Beam.Sandbox.LinuxBackend.Execution

  @doc """
  Builds the POSIX `/bin/sh` wrapper argv that enforces a hard byte cap on the
  host `stderr` log file while preserving exact command exit status and zero
  shell interpolation.
  """
  @spec build_bounded_stderr_wrapper_args(String.t(), pos_integer(), String.t(), [String.t()]) ::
          [String.t()]
  defdelegate build_bounded_stderr_wrapper_args(stderr_path, max_stderr_bytes, cmd, args),
    to: Beam.Sandbox.LinuxBackend.Execution

  @doc """
  Executes `spec` inside an offline Linux Bubblewrap + cgroup v2 sandbox,
  enforcing preflight verification, read-only fixture digest verification,
  wall-clock timeout, bounded redaction via `Beam.Redactor`, and confirmed
  temp-dir + process-group cleanup.
  """
  @spec run_check(RunSpec.t(), keyword()) :: {:ok, RunResult.t()} | {:error, term()}
  defdelegate run_check(spec, opts \\ []), to: Beam.Sandbox.LinuxBackend.Execution

  @doc """
  Cancels an active Linux sandbox execution by sending a cancel signal to its
  supervising runner process and issuing `SIGKILL` to its systemd cgroup scope.
  """
  @spec cancel(String.t(), keyword()) :: :ok | {:error, term()}
  defdelegate cancel(execution_id, opts \\ []), to: Beam.Sandbox.LinuxBackend.Execution

  @doc """
  Verifies that the ephemeral work directory is deleted, `os_pid` has exited,
  and zero processes remain in the execution's cgroup scope.

  Fails closed (`cleaned?: false`) on missing tracking records, `\"deactivating\"`
  scopes, unverified task counts (`\"[not set]\"`), or `systemctl` errors/absence.
  """
  @spec verify_cleanup(String.t(), keyword()) :: {:ok, CleanupReceipt.t()}
  defdelegate verify_cleanup(execution_id, opts \\ []), to: Beam.Sandbox.LinuxBackend.Execution
end
