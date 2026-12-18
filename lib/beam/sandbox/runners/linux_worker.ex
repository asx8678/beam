defmodule Beam.Sandbox.Runners.LinuxWorker do
  @moduledoc """
  Non-Docker Linux worker client implementing `Beam.Sandbox.Runner`.

  Supports two non-Docker topologies behind one uniform contract:
  1. **Local Linux (`:local_linux`)** — when running natively on Linux without a
     remote SSH worker configured, delegates directly to
     `Beam.Sandbox.LinuxBackend`.
  2. **Remote / VM Linux Worker over SSH `ForceCommand` (`:ssh_force_command`)**
     — connects to a dedicated Lima ARM64 Linux VM (zero Docker, `mounts: []`)
     or remote Linux host over hardened non-interactive SSH (`BatchMode=yes`,
     `IdentitiesOnly=yes`, `ForwardAgent=no`, `ClearAllForwardings=yes`,
     `PermitLocalCommand=no`) exchanging NDJSON JSON-RPC command envelopes
     (`preflight`, `run_check`, `cancel`, `verify_cleanup`).

  Fail-closed guarantees:
  - Docker is explicitly excluded (`{:error, :docker_explicitly_excluded}`).
  - Unconfigured on macOS/non-Linux returns a blocked capability report and
    refuses execution (`{:error, :linux_worker_not_configured}`) with zero host
    fallback.
  - On transport disconnect or timeout during `run_check/2`, forces a remote
    `cancel` + `verify_cleanup` round-trip before returning.
  """
  alias Beam.Sandbox.Runner
  alias Beam.Sandbox.Runner.RunSpec
  @behaviour Beam.Sandbox.Runner

  @impl Runner
  defdelegate capabilities(opts \\ []), to: Beam.Sandbox.Runners.LinuxWorker.Transport

  @impl Runner
  defdelegate preflight(opts \\ []), to: Beam.Sandbox.Runners.LinuxWorker.Transport

  @impl Runner
  defdelegate run_check(spec, opts \\ []), to: Beam.Sandbox.Runners.LinuxWorker.Transport

  @impl Runner
  defdelegate cancel(execution_id, opts \\ []), to: Beam.Sandbox.Runners.LinuxWorker.Transport

  @impl Runner
  defdelegate verify_cleanup(execution_id, opts \\ []),
    to: Beam.Sandbox.Runners.LinuxWorker.Transport

  @doc """
  Builds hardened, non-interactive OpenSSH argv for connecting to a
  `ForceCommand`-restricted Linux sandbox worker.
  """
  @spec build_ssh_args(map()) :: {:ok, {String.t(), [String.t()]}} | {:error, term()}
  defdelegate build_ssh_args(config), to: Beam.Sandbox.Runners.LinuxWorker.Transport

  @doc """
  Encodes a single NDJSON JSON-RPC command envelope for the Linux worker.
  """
  @spec encode_envelope(String.t(), map(), String.t() | nil) :: String.t()
  defdelegate encode_envelope(action, payload, request_id \\ nil),
    to: Beam.Sandbox.Runners.LinuxWorker.Transport

  @doc """
  Decodes and validates a single NDJSON reply envelope from the Linux worker.
  """
  @spec decode_envelope(binary()) :: {:ok, map()} | {:error, term()}
  defdelegate decode_envelope(line), to: Beam.Sandbox.Runners.LinuxWorker.Transport

  @doc """
  Computes the content-addressed staging manifest for pinned source, deps, and
  read-only fixtures transferred to a remote Linux worker.
  """
  @spec stage_manifest(RunSpec.t()) :: {:ok, map()} | {:error, term()}
  defdelegate stage_manifest(spec), to: Beam.Sandbox.Runners.LinuxWorker.Transport
end
