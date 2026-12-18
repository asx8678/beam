defmodule Beam.Sandbox.Policy do
  @moduledoc """
  Pure, server-owned test policy engine invoked before every sandboxed check or
  external test-data request.

  Agent claims (such as `"offline": true` or free-form rationale text) are
  strictly untrusted proposals. `evaluate/2` enforces fail-closed classification
  into exactly three outcomes:

  - `{:automatic, %PolicyDecision{}}` — registered check fits the preapproved
    offline profile (`"ex_sandbox_bwrap_offline"`), Linux isolation is verified,
    inputs are pinned read-only, workspace is disposable, limits are within
    project ceilings, and zero host secrets/user dirs/sockets or external
    networking are permitted.
  - `{:approval_needed, %PolicyDecision{}}` — registered check + verified Linux
    isolation + permitted narrow read-only connector exception at an immutable
    40- or 64-character commit SHA. Generates server-authored
    `exact_operation`, `what_leaves_machine`, `what_test_receives`,
    `binding_digest`, and bounded `expires_at` (`30..900s`, default `300s`),
    keeping `agent_rationale` strictly separate as untrusted text.
  - `{:blocked, %PolicyDecision{}}` — unconditionally blocks Docker, production
    access, destructive actions, unrestricted internet, direct credentials/host
    secrets, unregistered checks, mutable external refs, excessive resource
    limits, and missing Linux isolation — always returning concrete
    `policy_rule`, `reason`, and `remediation` with `overridable: false`.
  """
  defmodule PolicyDecision do
    @moduledoc """
    Structured, immutable output of `Beam.Sandbox.Policy.evaluate/2`.
    """

    @type outcome :: :automatic | :approval_needed | :blocked

    @type t :: %__MODULE__{
            outcome: outcome(),
            decision_kind: atom() | nil,
            profile: String.t(),
            check_name: String.t() | nil,
            policy_version: pos_integer(),
            policy_rule: atom(),
            reason: String.t(),
            remediation: String.t() | nil,
            overridable: boolean(),
            base_commit_sha: String.t() | nil,
            candidate_commit_sha: String.t() | nil,
            target_revision_sha: String.t() | nil,
            inputs_digest: String.t() | nil,
            check_digest: String.t() | nil,
            environment_digest: String.t() | nil,
            binding_digest: String.t() | nil,
            action_type: String.t() | nil,
            resource_canonical: map() | nil,
            exact_operation: String.t() | nil,
            what_leaves_machine: String.t() | nil,
            what_test_receives: String.t() | nil,
            agent_rationale: String.t() | nil,
            ttl_sec: pos_integer() | nil,
            expires_at: DateTime.t() | nil,
            sandbox_spec: map() | nil,
            runner_capabilities: map() | nil
          }

    defstruct outcome: :blocked,
              decision_kind: nil,
              profile: "ex_sandbox_bwrap_offline",
              check_name: nil,
              policy_version: 1,
              policy_rule: :unspecified_block,
              reason: "",
              remediation: nil,
              overridable: false,
              base_commit_sha: nil,
              candidate_commit_sha: nil,
              target_revision_sha: nil,
              inputs_digest: nil,
              check_digest: nil,
              environment_digest: nil,
              binding_digest: nil,
              action_type: nil,
              resource_canonical: nil,
              exact_operation: nil,
              what_leaves_machine: nil,
              what_test_receives: nil,
              agent_rationale: nil,
              ttl_sec: nil,
              expires_at: nil,
              sandbox_spec: nil,
              runner_capabilities: nil
  end

  @doc """
  Returns the canonical default offline sandbox profile identifier.
  """
  @spec default_profile() :: String.t()
  defdelegate default_profile(), to: Beam.Sandbox.Policy.Evaluation

  @doc """
  Returns the default hard resource limits enforced on offline sandboxes.
  """
  @spec default_limits() :: map()
  defdelegate default_limits(), to: Beam.Sandbox.Policy.Evaluation

  @doc """
  Evaluates a test execution or external test-access request against project
  policy and runner isolation capabilities.

  Returns:
  - `{:automatic, %PolicyDecision{}}`
  - `{:approval_needed, %PolicyDecision{}}`
  - `{:blocked, %PolicyDecision{}}`
  """
  @spec evaluate(map(), map() | keyword()) ::
          {:automatic, PolicyDecision.t()}
          | {:approval_needed, PolicyDecision.t()}
          | {:blocked, PolicyDecision.t()}
  defdelegate evaluate(request, context \\ %{}), to: Beam.Sandbox.Policy.Evaluation

  @doc """
  Computes a deterministic lowercase 64-character SHA-256 hex digest over the
  canonicalized verification binding fields:

  - `commit_sha`
  - `inputs_digest`
  - `check_digest`
  - `environment_digest`
  - `policy_version`
  - optional `frozen_reproducer_digest`
  """
  @spec compute_composite_binding_digest(map()) :: String.t()
  defdelegate compute_composite_binding_digest(params), to: Beam.Sandbox.Policy.Evaluation

  @doc """
  Computes a deterministic lowercase 64-character SHA-256 hex binding digest for
  a single-use approval request.
  """
  @spec compute_request_binding_digest(map()) :: String.t()
  defdelegate compute_request_binding_digest(params), to: Beam.Sandbox.Policy.Evaluation

  @doc """
  Computes a deterministic SHA-256 digest over a list of pinned input
  references/fixtures.
  """
  @spec compute_inputs_digest(term()) :: String.t()
  defdelegate compute_inputs_digest(inputs), to: Beam.Sandbox.Policy.Evaluation

  @doc """
  Computes a deterministic SHA-256 digest over a registered check definition.
  """
  @spec compute_check_digest(map()) :: String.t()
  defdelegate compute_check_digest(check), to: Beam.Sandbox.Policy.Evaluation

  @doc """
  Returns `true` iff `sha` is a full immutable 40-char SHA-1 or 64-char SHA-256
  hexadecimal commit ID.
  """
  @spec valid_commit_sha?(term()) :: boolean()
  defdelegate valid_commit_sha?(sha), to: Beam.Sandbox.Policy.Evaluation

  @doc """
  Encodes any Elixir term into deterministic canonical JSON with lexicographically
  sorted object keys at every nesting depth.
  """
  @spec canonical_json(term()) :: String.t()
  defdelegate canonical_json(term), to: Beam.Sandbox.Policy.Evaluation

  @doc """
  Validates a host filesystem path intended for read-only sandbox bind-mounting.

  Enforces:
  - No NUL bytes, tilde/variable expansion, or forbidden host secret fragments.
  - Component-by-component canonical symlink resolution (failing closed on loops).
  - Canonical path must not point to user home root, host secret paths, or
    `$BEAM_STATE_DIR` root (only `worktrees/` and `snapshots/` subdirs are permitted).
  - Canonical path must reside inside an allowed host root.
  """
  @spec validate_host_mount_path(term(), keyword()) :: {:ok, String.t()} | {:error, term()}
  defdelegate validate_host_mount_path(path, opts \\ []), to: Beam.Sandbox.Policy.Evaluation

  @doc """
  Returns true when a raw or canonical host path targets a forbidden host secret
  location, home directory marker, or system sensitive directory.
  """
  @spec forbidden_host_path?(term()) :: boolean()
  defdelegate forbidden_host_path?(path), to: Beam.Sandbox.Policy.Evaluation

  @doc """
  Returns true when `sha` is a valid 64-character hexadecimal SHA-256 digest.
  """
  @spec valid_sha256?(term()) :: boolean()
  defdelegate valid_sha256?(sha), to: Beam.Sandbox.Policy.Evaluation
end
