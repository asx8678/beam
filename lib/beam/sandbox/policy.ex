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

  alias Beam.Connectors.Source
  alias Beam.Connectors.Source.FetchDescription
  alias Beam.Sandbox.Runner
  alias Beam.Sandbox.Runner.CapabilityReport

  @default_profile "ex_sandbox_bwrap_offline"
  @default_ttl_sec 300
  @min_ttl_sec 30
  @max_ttl_sec 900

  @default_limits %{
    wall_timeout_sec: 120,
    cpu_millicores: 2_000,
    memory_mb: 2_048,
    max_pids: 256,
    max_output_bytes: 262_144
  }

  @max_project_limits %{
    wall_timeout_sec: 600,
    cpu_millicores: 8_000,
    memory_mb: 8_192,
    max_pids: 1_024,
    max_output_bytes: 1_048_576
  }

  @default_safe_env [
    {"PATH", "/usr/local/bin:/usr/bin:/bin"},
    {"HOME", "/work/home"},
    {"TMPDIR", "/work/tmp"},
    {"MIX_ENV", "test"},
    {"MIX_OFFLINE", "true"},
    {"LANG", "C.UTF-8"},
    {"LC_ALL", "C.UTF-8"}
  ]

  @sha_regex ~r/\A([0-9a-fA-F]{40}|[0-9a-fA-F]{64})\z/

  @destructive_operations MapSet.new([
                            "write",
                            "write_file",
                            "delete",
                            "delete_file",
                            "drop",
                            "drop_table",
                            "truncate",
                            "push",
                            "git_push",
                            "deploy",
                            "mutate",
                            "rm_rf",
                            "modify_external",
                            "exec_host",
                            "shell_host"
                          ])

  @forbidden_env_patterns [
    ~r/SECRET/i,
    ~r/TOKEN/i,
    ~r/PASSWORD/i,
    ~r/PASSWD/i,
    ~r/API_KEY/i,
    ~r/PRIVATE_KEY/i,
    ~r/_PAT$/i,
    ~r/^AZURE_DEVOPS/i,
    ~r/^AWS_/i,
    ~r/^GITHUB_/i,
    ~r/^KIRO_/i,
    ~r/^COOKIE$/i,
    ~r/^AUTHORIZATION$/i
  ]

  @forbidden_host_path_fragments [
    "docker.sock",
    "/.ssh",
    "/.aws",
    "/.gnupg",
    "/.kube",
    "/.config/kiro",
    "/etc/shadow",
    "/etc/sudoers",
    "operator.token",
    "secret_key_base",
    "$HOME",
    "~/"
  ]

  @prod_env_names MapSet.new(["prod", "production", "live", "prd"])

  @prod_url_regex ~r/(^|[\/\.:_-])(prod|production|live-db|prod-db|rds\.amazonaws\.com)([\/\.:_-]|$)/i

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
  def default_profile, do: @default_profile

  @doc """
  Returns the default hard resource limits enforced on offline sandboxes.
  """
  @spec default_limits() :: map()
  def default_limits, do: @default_limits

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
  def evaluate(request, context \\ %{}) when is_map(request) do
    ctx = normalize_context(context)
    project = ctx.project
    policy_version = resolve_policy_version(request, ctx, project)
    check_name = get_str(request, :check_name)
    agent_rationale = get_str(request, :agent_rationale) || get_str(request, :purpose) || ""

    base = %{
      check_name: check_name,
      policy_version: policy_version,
      agent_rationale: agent_rationale,
      profile: @default_profile
    }

    with :ok <- check_not_docker(request, project, base),
         :ok <- check_not_production(request, base),
         :ok <- check_not_destructive(request, base),
         :ok <- check_no_direct_credentials_or_host_secrets(request, base),
         :ok <- check_no_unrestricted_internet(request, base),
         {:ok, registered_check} <- lookup_registered_check(request, project, base),
         :ok <- check_profile_allowed(request, registered_check, base),
         {:ok, commits} <- validate_run_commits(request, ctx, base),
         {:ok, limits} <- resolve_and_validate_limits(request, registered_check, project, base),
         {:ok, cap_report} <- verify_linux_isolation(ctx, base) do
      case extract_external_resource(request) do
        nil ->
          evaluate_automatic(request, ctx, registered_check, commits, limits, cap_report, base)

        external_req ->
          evaluate_external_exception(
            request,
            ctx,
            project,
            registered_check,
            commits,
            cap_report,
            external_req,
            base
          )
      end
    end
  end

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
  def compute_composite_binding_digest(params) when is_map(params) do
    canonical_map = %{
      "commit_sha" => normalize_sha_or_nil(get_any(params, :commit_sha)),
      "inputs_digest" => get_any(params, :inputs_digest),
      "check_digest" => get_any(params, :check_digest),
      "frozen_reproducer_digest" => get_any(params, :frozen_reproducer_digest),
      "environment_digest" => get_any(params, :environment_digest),
      "policy_version" => normalize_int(get_any(params, :policy_version), 1)
    }

    canonical_map
    |> canonical_json()
    |> sha256_hex()
  end

  @doc """
  Computes a deterministic lowercase 64-character SHA-256 hex binding digest for
  a single-use approval request.
  """
  @spec compute_request_binding_digest(map()) :: String.t()
  def compute_request_binding_digest(params) when is_map(params) do
    canonical_map = %{
      "run_id" => get_any(params, :run_id),
      "task_id" => get_any(params, :task_id),
      "attempt_id" => get_any(params, :attempt_id),
      "check_name" => get_any(params, :check_name),
      "base_commit_sha" => normalize_sha_or_nil(get_any(params, :base_commit_sha)),
      "candidate_commit_sha" => normalize_sha_or_nil(get_any(params, :candidate_commit_sha)),
      "target_revision_sha" => normalize_sha_or_nil(get_any(params, :target_revision_sha)),
      "inputs_digest" => get_any(params, :inputs_digest),
      "policy_version" => normalize_int(get_any(params, :policy_version), 1),
      "runner_profile" => get_any(params, :runner_profile) || @default_profile,
      "action_type" => get_any(params, :action_type),
      "resource_canonical" => get_any(params, :resource_canonical)
    }

    canonical_map
    |> canonical_json()
    |> sha256_hex()
  end

  @doc """
  Computes a deterministic SHA-256 digest over a list of pinned input
  references/fixtures.
  """
  @spec compute_inputs_digest(term()) :: String.t()
  def compute_inputs_digest(inputs) do
    normalized =
      case inputs do
        list when is_list(list) ->
          list
          |> Enum.map(&canonicalize/1)
          |> Enum.sort_by(&Jason.encode!/1)

        other ->
          canonicalize(other)
      end

    normalized
    |> Jason.encode!()
    |> sha256_hex()
  end

  @doc """
  Computes a deterministic SHA-256 digest over a registered check definition.
  """
  @spec compute_check_digest(map()) :: String.t()
  def compute_check_digest(check) when is_map(check) do
    %{
      "name" => get_str(check, :name),
      "command" => get_any(check, :command),
      "runner_profile" => normalize_profile(get_any(check, :runner_profile)),
      "preapproved_offline" => truthy?(get_any(check, :preapproved_offline)),
      "limits" => get_any(check, :limits) || %{}
    }
    |> canonical_json()
    |> sha256_hex()
  end

  @doc """
  Returns `true` iff `sha` is a full immutable 40-char SHA-1 or 64-char SHA-256
  hexadecimal commit ID.
  """
  @spec valid_commit_sha?(term()) :: boolean()
  def valid_commit_sha?(sha) when is_binary(sha) do
    Regex.match?(@sha_regex, String.trim(sha))
  end

  def valid_commit_sha?(_), do: false

  @doc """
  Encodes any Elixir term into deterministic canonical JSON with lexicographically
  sorted object keys at every nesting depth.
  """
  @spec canonical_json(term()) :: String.t()
  def canonical_json(term) do
    term
    |> canonicalize()
    |> Jason.encode!()
  end

  # ---------------------------------------------------------------------------
  # Fail-Closed Block Rules (Strict Precedence Order, Zero Override)
  # ---------------------------------------------------------------------------

  defp check_not_docker(request, project, base) do
    req_profile = get_any(request, :runner_profile) || get_any(request, :profile)
    req_mech = get_any(request, :mechanism) || get_any(request, :backend)
    proj_profile = project |> get_map(:sandbox_profile, :sandbox_profile_json) |> get_any(:profile)

    docker_requested? =
      mentions_docker?(req_profile) or mentions_docker?(req_mech) or mentions_docker?(proj_profile)

    if docker_requested? do
      blocked(
        base,
        :docker_excluded,
        "Docker-based sandboxes are explicitly prohibited by policy.",
        "Configure the project check to use profile `#{@default_profile}` on a non-Docker Linux worker (Bubblewrap + cgroups v2)."
      )
    else
      :ok
    end
  end

  defp check_not_production(request, base) do
    target_env =
      (get_str(request, :target_env) || get_str(request, :environment) || "")
      |> String.downcase()

    resource = extract_external_resource(request) || %{}
    res_env = (get_str(resource, :environment) || get_str(resource, :target_env) || "") |> String.downcase()

    urls_and_targets =
      [
        get_str(request, :target_url),
        get_str(request, :database_url),
        get_str(request, :service_url),
        get_str(request, :endpoint),
        get_str(resource, :url),
        get_str(resource, :endpoint),
        get_str(resource, :repository),
        get_str(resource, :path)
      ]
      |> Enum.reject(&is_nil/1)

    is_prod? =
      truthy?(get_any(request, :production_access)) or
        truthy?(get_any(request, :prod_access)) or
        truthy?(get_any(resource, :production)) or
        MapSet.member?(@prod_env_names, target_env) or
        MapSet.member?(@prod_env_names, res_env) or
        Enum.any?(urls_and_targets, fn item ->
          url_like? =
            String.starts_with?(item, [
              "http://",
              "https://",
              "postgres://",
              "postgresql://",
              "mysql://",
              "redis://"
            ])

          url_like? and Regex.match?(@prod_url_regex, item)
        end) or
        Enum.any?(
          [
            get_str(request, :target_url),
            get_str(request, :database_url),
            get_str(request, :service_url)
          ],
          fn u -> is_binary(u) and Regex.match?(@prod_url_regex, u) end
        )

    if is_prod? do
      blocked(
        base,
        :production_access_prohibited,
        "Production environment, live production service, or production database access is strictly prohibited.",
        "Export a sanitized local fixture snapshot from an approved non-production pipeline and attach it as a read-only test input."
      )
    else
      :ok
    end
  end

  defp check_not_destructive(request, base) do
    op = (get_str(request, :operation) || get_str(request, :action) || "") |> String.downcase()

    is_destructive? =
      truthy?(get_any(request, :destructive)) or
        MapSet.member?(@destructive_operations, op)

    if is_destructive? do
      blocked(
        base,
        :destructive_action_prohibited,
        "Destructive or mutating external action `#{if op == "", do: "destructive", else: op}` is strictly prohibited in test execution.",
        "Restrict test inputs to immutable read-only fixtures; code edits are permitted only inside isolated Git worktrees."
      )
    else
      :ok
    end
  end

  defp check_no_direct_credentials_or_host_secrets(request, base) do
    requested_mounts =
      (get_list(request, :mounts) ++ get_list(request, :host_mounts) ++ get_list(request, :extra_mounts))
      |> Enum.map(&mount_path_string/1)

    requested_env_keys =
      request
      |> get_any(:env)
      |> extract_env_keys()

    direct_creds? =
      truthy?(get_any(request, :direct_credentials)) or
        truthy?(get_any(request, :pass_secrets)) or
        truthy?(get_any(request, :include_host_env)) or
        truthy?(get_any(request, :mount_home)) or
        truthy?(get_any(request, :host_sockets)) or
        not is_nil(get_any(request, :credentials)) or
        not is_nil(get_any(request, :secret_env)) or
        Enum.any?(requested_mounts, &forbidden_host_path?/1) or
        Enum.any?(requested_env_keys, &forbidden_env_key?/1)

    if direct_creds? do
      blocked(
        base,
        :direct_credentials_or_host_secrets_prohibited,
        "Direct credentials, host secrets, user home directories, and host service sockets are strictly prohibited inside test sandboxes.",
        "Keep service credentials strictly inside trusted Elixir connectors outside the sandbox, or supply a sanitized local fixture snapshot."
      )
    else
      :ok
    end
  end

  defp check_no_unrestricted_internet(request, base) do
    network = get_any(request, :network)
    egress_urls = get_list(request, :egress_urls)
    has_external_connector_req = not is_nil(extract_external_resource(request))

    network_requested? =
      truthy?(get_any(request, :allow_internet)) or
        truthy?(get_any(request, :unrestricted_internet)) or
        network in [:open, :internet, :unrestricted, :public, "open", "internet", "unrestricted", "public"] or
        egress_urls != [] or
        (truthy?(get_any(request, :live_service)) and not has_external_connector_req)

    if network_requested? do
      blocked(
        base,
        :unrestricted_internet_prohibited,
        "Unrestricted internet access and direct live-service networking are prohibited inside test sandboxes.",
        "Preload dependencies into the offline profile, attach a sanitized local snapshot, or request a single pinned read-only file through a permitted connector."
      )
    else
      :ok
    end
  end

  defp lookup_registered_check(request, project, base) do
    check_name = base.check_name
    ad_hoc_command = get_any(request, :ad_hoc_command)

    cond do
      not is_nil(ad_hoc_command) ->
        blocked(
          base,
          :unregistered_check,
          "Ad-hoc unregistered commands are prohibited; only project-registered checks may execute.",
          "Register the check in project setup under `named_checks` with profile `#{@default_profile}`."
        )

      is_nil(check_name) or check_name == "" ->
        blocked(
          base,
          :unregistered_check,
          "No registered `check_name` was provided in the test execution request.",
          "Specify a check name registered in the project's `named_checks` configuration."
        )

      true ->
        checks = get_list_from_project(project, :named_checks, :named_checks_json)

        case Enum.find(checks, fn c -> is_map(c) and get_str(c, :name) == check_name end) do
          nil ->
            blocked(
              base,
              :unregistered_check,
              "Check `#{check_name}` is not registered in this project's `named_checks` policy.",
              "Register `#{check_name}` in project Setup with profile `#{@default_profile}` before requesting execution."
            )

          check ->
            {:ok, check}
        end
    end
  end

  defp check_profile_allowed(request, registered_check, base) do
    check_profile = normalize_profile(get_any(registered_check, :runner_profile))
    req_profile =
      case get_any(request, :runner_profile) || get_any(request, :profile) do
        nil -> check_profile
        raw -> normalize_profile(raw)
      end

    if check_profile == @default_profile and req_profile == @default_profile do
      :ok
    else
      blocked(
        base,
        :unapproved_runner_profile,
        "Runner profile `#{req_profile}` (registered: `#{check_profile}`) is not permitted; only `#{@default_profile}` is approved.",
        "Configure the check to run under profile `#{@default_profile}`."
      )
    end
  end

  defp validate_run_commits(request, ctx, base) do
    base_sha = get_str(request, :base_commit_sha) || ctx.base_commit_sha
    candidate_sha =
      get_str(request, :candidate_commit_sha) ||
        get_str(request, :commit_sha) ||
        ctx.candidate_commit_sha ||
        base_sha

    cond do
      not is_nil(base_sha) and not valid_commit_sha?(base_sha) ->
        blocked(
          base,
          :unpinned_revision_prohibited,
          "Base commit `#{base_sha}` is not a full immutable 40- or 64-character commit SHA.",
          "Pin an immutable full commit SHA before executing checks or requesting test access."
        )

      is_nil(candidate_sha) or not valid_commit_sha?(candidate_sha) ->
        blocked(
          base,
          :unpinned_revision_prohibited,
          "Target commit `#{candidate_sha || "nil"}` is not a full immutable 40- or 64-character commit SHA.",
          "Pin an immutable full 40- or 64-character commit SHA (mutable branches, tags, and short SHAs are prohibited)."
        )

      true ->
        norm_candidate = String.downcase(String.trim(candidate_sha))
        norm_base = if base_sha, do: String.downcase(String.trim(base_sha)), else: norm_candidate
        {:ok, %{base_commit_sha: norm_base, candidate_commit_sha: norm_candidate}}
    end
  end

  defp resolve_and_validate_limits(request, registered_check, project, base) do
    project_profile = get_map(project, :sandbox_profile, :sandbox_profile_json)
    project_caps = merge_limits(@max_project_limits, get_any(project_profile, :max_limits) || %{})
    check_defaults = merge_limits(@default_limits, get_any(registered_check, :limits) || %{})
    effective = merge_limits(check_defaults, get_any(request, :limits) || %{})

    exceeded =
      Enum.filter(effective, fn {k, v} ->
        cap = Map.get(project_caps, k)
        not is_integer(v) or v <= 0 or (is_integer(cap) and v > cap)
      end)

    if exceeded == [] do
      {:ok, effective}
    else
      details =
        Enum.map_join(exceeded, ", ", fn {k, v} ->
          "#{k}=#{inspect(v)} (max #{Map.get(project_caps, k)})"
        end)

      blocked(
        base,
        :resource_limits_exceeded,
        "Requested sandbox resource limits exceed project caps: #{details}.",
        "Reduce requested CPU, memory, PID, output, or timeout limits to fit within the project sandbox ceiling."
      )
    end
  end

  defp verify_linux_isolation(ctx, base) do
    report_result =
      case ctx.runner_capabilities do
        %CapabilityReport{} = rep ->
          {:ok, rep}

        map when is_map(map) ->
          {:ok, struct(CapabilityReport, normalize_atom_keys(map))}

        nil ->
          Runner.capabilities(ctx.runner_opts)
      end

    case report_result do
      {:ok, %CapabilityReport{available?: true, status: status} = rep}
      when status in [:ok, :fake_runner] ->
        {:ok, rep}

      {:ok, %CapabilityReport{} = rep} ->
        blocked(
          Map.put(base, :runner_capabilities, Map.from_struct(rep)),
          :missing_linux_isolation,
          "Linux sandbox isolation is unavailable (#{inspect(rep.reason || rep.status)}). Direct host execution is strictly prohibited.",
          "Configure and verify a non-Docker Linux worker with ExSandbox + Bubblewrap (`bwrap`) + unprivileged namespaces + cgroups v2, or defer execution until a verified Linux worker is available."
        )

      {:error, reason} ->
        blocked(
          base,
          :missing_linux_isolation,
          "Linux sandbox capability preflight failed (#{inspect(reason)}). Direct host execution is strictly prohibited.",
          "Configure and verify a non-Docker Linux worker with ExSandbox + Bubblewrap (`bwrap`) + unprivileged namespaces + cgroups v2."
        )
    end
  end

  # ---------------------------------------------------------------------------
  # Automatic Offline Profile vs. Permitted Narrow Exception
  # ---------------------------------------------------------------------------

  defp evaluate_automatic(request, ctx, registered_check, commits, limits, cap_report, base) do
    preapproved? = truthy?(get_any(registered_check, :preapproved_offline))
    inputs = get_list(request, :pinned_inputs) ++ get_list(request, :fixtures)

    cond do
      not preapproved? ->
        blocked(
          base,
          :check_not_preapproved_offline,
          "Registered check `#{base.check_name}` is not marked `preapproved_offline: true`.",
          "Enable `preapproved_offline` for `#{base.check_name}` in project Setup after verifying its offline dependencies."
        )

      Enum.any?(inputs, fn inp -> is_map(inp) and truthy?(get_any(inp, :missing)) end) ->
        blocked(
          base,
          :missing_pinned_inputs,
          "Required local fixture input is missing and no permitted read-only connector exception was requested.",
          "Attach a sanitized local fixture snapshot or request a single pinned file via an enabled read-only connector."
        )

      true ->
        env_digest = ctx.environment_digest || cap_report.environment_digest
        check_digest = compute_check_digest(registered_check)
        inputs_digest = get_str(request, :inputs_digest) || compute_inputs_digest(inputs)

        composite_digest =
          compute_composite_binding_digest(%{
            commit_sha: commits.candidate_commit_sha,
            inputs_digest: inputs_digest,
            check_digest: check_digest,
            frozen_reproducer_digest: get_str(request, :frozen_reproducer_digest),
            environment_digest: env_digest,
            policy_version: base.policy_version
          })

        sandbox_spec = %{
          profile: @default_profile,
          network: :none,
          command: get_any(registered_check, :command),
          commit_sha: commits.candidate_commit_sha,
          read_only_mounts: %{
            source_path: get_str(request, :source_path) || get_str(registered_check, :source_path),
            deps_path: get_str(request, :deps_path) || get_str(registered_check, :deps_path),
            fixtures: inputs
          },
          writable_workspace: :disposable_ephemeral,
          env_clear: true,
          env: @default_safe_env,
          limits: limits,
          excluded_host_surfaces: [
            :host_secrets,
            :user_home_dirs,
            :service_sockets,
            :docker_socket,
            :external_network
          ]
        }

        {:automatic,
         %PolicyDecision{
           outcome: :automatic,
           decision_kind: nil,
           profile: @default_profile,
           check_name: base.check_name,
           policy_version: base.policy_version,
           policy_rule: :preapproved_offline_profile,
           reason:
             "Registered check `#{base.check_name}` satisfies preapproved offline profile `#{@default_profile}` with verified Linux isolation.",
           remediation: nil,
           overridable: false,
           base_commit_sha: commits.base_commit_sha,
           candidate_commit_sha: commits.candidate_commit_sha,
           target_revision_sha: nil,
           inputs_digest: inputs_digest,
           check_digest: check_digest,
           environment_digest: env_digest,
           binding_digest: composite_digest,
           agent_rationale: base.agent_rationale,
           sandbox_spec: sandbox_spec,
           runner_capabilities: Map.from_struct(cap_report)
         }}
    end
  end

  defp evaluate_external_exception(
         request,
         ctx,
         project,
         registered_check,
         commits,
         cap_report,
         external_req,
         base
       ) do
    operation = (get_str(request, :operation) || get_str(external_req, :operation) || "read_file") |> String.downcase()
    connector_name = get_str(external_req, :connector) || "azure_devops"
    raw_sha = get_str(external_req, :commit_sha) || get_str(external_req, :revision)
    raw_path = get_str(external_req, :path)

    cond do
      operation != "read_file" ->
        blocked(
          base,
          :unsupported_connector_operation,
          "Connector operation `#{operation}` is prohibited; only single-file `read_file` exceptions are permitted.",
          "Request a single pinned read-only file or attach a sanitized local snapshot."
        )

      not valid_commit_sha?(raw_sha) ->
        blocked(
          base,
          :mutable_external_ref_prohibited,
          "External connector reference `#{raw_sha || "nil"}` is not an immutable 40- or 64-character commit SHA (mutable branches, tags, and short SHAs are prohibited).",
          "Resolve and pin the exact full 40- or 64-character commit SHA, or attach an approved local sanitized snapshot."
        )

      true ->
        with {:ok, normalized_path} <- validate_external_path(raw_path, base),
             {:ok, spec} <- normalize_external_spec(external_req, connector_name, raw_sha, normalized_path, base),
             :ok <- check_connector_permitted(project, spec, base),
             {:ok, %FetchDescription{} = desc} <-
               describe_via_connector(spec, ctx.connector_opts, base) do
          ttl_sec = clamp_ttl(get_any(request, :ttl_sec))
          expires_at = DateTime.add(ctx.now, ttl_sec, :second)
          env_digest = ctx.environment_digest || cap_report.environment_digest
          check_digest = compute_check_digest(registered_check)

          inputs = get_list(request, :pinned_inputs) ++ get_list(request, :fixtures)
          inputs_digest = get_str(request, :inputs_digest) || compute_inputs_digest(inputs)

          binding_digest =
            compute_request_binding_digest(%{
              run_id: get_str(request, :run_id) || ctx.run_id,
              task_id: get_str(request, :task_id) || ctx.task_id,
              attempt_id: get_str(request, :attempt_id) || ctx.attempt_id,
              check_name: base.check_name,
              base_commit_sha: commits.base_commit_sha,
              candidate_commit_sha: commits.candidate_commit_sha,
              target_revision_sha: desc.full_commit_sha,
              inputs_digest: inputs_digest,
              policy_version: base.policy_version,
              runner_profile: @default_profile,
              action_type: desc.action_type,
              resource_canonical: desc.resource_canonical
            })

          {:approval_needed,
           %PolicyDecision{
             outcome: :approval_needed,
             decision_kind: :test_access_fetch,
             profile: @default_profile,
             check_name: base.check_name,
             policy_version: base.policy_version,
             policy_rule: :permitted_readonly_connector_exception,
             reason:
               "Check `#{base.check_name}` requires one-time operator approval to fetch a single pinned read-only file via `#{connector_name}`.",
             remediation:
               "Approve with Fetch once, Deny to leave the check unverified while independent work continues, or attach a sanitized local snapshot.",
             overridable: false,
             base_commit_sha: commits.base_commit_sha,
             candidate_commit_sha: commits.candidate_commit_sha,
             target_revision_sha: desc.full_commit_sha,
             inputs_digest: inputs_digest,
             check_digest: check_digest,
             environment_digest: env_digest,
             binding_digest: binding_digest,
             action_type: desc.action_type,
             resource_canonical: desc.resource_canonical,
             exact_operation: desc.exact_operation,
             what_leaves_machine: desc.what_leaves_machine,
             what_test_receives: desc.what_test_receives,
             # Strictly separated untrusted agent text — never merged into server-authored fields
             agent_rationale: base.agent_rationale,
             ttl_sec: ttl_sec,
             expires_at: expires_at,
             sandbox_spec: nil,
             runner_capabilities: Map.from_struct(cap_report)
           }}
        end
    end
  end

  defp validate_external_path(raw_path, base) do
    case Source.validate_path(raw_path) do
      {:ok, normalized} ->
        {:ok, normalized}

      {:error, _} ->
        blocked(
          base,
          :invalid_resource_path,
          "Requested external file path `#{inspect(raw_path)}` is invalid or contains disallowed traversal/wildcard characters.",
          "Provide a single exact normalized repository path without `..`, backslashes, or glob wildcards."
        )
    end
  end

  defp normalize_external_spec(external_req, connector_name, raw_sha, normalized_path, base) do
    spec_input = %{
      connector: connector_name,
      organization: get_str(external_req, :organization),
      project: get_str(external_req, :project),
      repository: get_str(external_req, :repository),
      commit_sha: raw_sha,
      path: normalized_path,
      expected_format: get_any(external_req, :expected_format),
      max_bytes: get_any(external_req, :max_bytes)
    }

    case Source.normalize_spec(spec_input) do
      {:ok, spec} ->
        {:ok, spec}

      {:error, reason} ->
        blocked(
          base,
          :invalid_connector_request,
          "External connector request failed validation (#{inspect(reason)}).",
          "Supply valid organization, project, repository, full commit SHA, and file path fields."
        )
    end
  end

  defp check_connector_permitted(project, spec, base) do
    connectors = get_list_from_project(project, :permitted_connectors, :permitted_connectors_json)

    allowed? =
      Enum.any?(connectors, fn cfg ->
        is_map(cfg) and
          truthy?(get_any(cfg, :enabled)) and
          (get_str(cfg, :connector) || "azure_devops") == spec.connector and
          (get_str(cfg, :scope) || "read_only") == "read_only" and
          matches_allowlist_field?(cfg, :organization, :organizations, spec.organization) and
          matches_allowlist_field?(cfg, :project, :projects, spec.project) and
          matches_allowlist_field?(cfg, :repository, :repositories, spec.repository) and
          matches_allowed_paths?(cfg, spec.path)
      end)

    if allowed? do
      :ok
    else
      blocked(
        base,
        :connector_not_permitted,
        "Read-only connector `#{spec.connector}` access to `#{spec.organization}/#{spec.project}/#{spec.repository}:#{spec.path}` is not permitted by project policy.",
        "Attach an approved local sanitized snapshot or explicitly allowlist this read-only repository in project Setup."
      )
    end
  end

  defp describe_via_connector(spec, connector_opts, base) do
    case Source.describe_request(spec, connector_opts) do
      {:ok, %FetchDescription{} = desc} ->
        {:ok, desc}

      {:error, reason} ->
        blocked(
          base,
          :connector_describe_failed,
          "Connector could not describe the requested pinned read (#{inspect(reason)}).",
          "Verify the connector configuration or attach a sanitized local snapshot."
        )
    end
  end

  # ---------------------------------------------------------------------------
  # Internal Helpers
  # ---------------------------------------------------------------------------

  defp blocked(base, policy_rule, reason, remediation) do
    {:blocked,
     %PolicyDecision{
       outcome: :blocked,
       decision_kind: nil,
       profile: Map.get(base, :profile, @default_profile),
       check_name: Map.get(base, :check_name),
       policy_version: Map.get(base, :policy_version, 1),
       policy_rule: policy_rule,
       reason: reason,
       remediation: remediation,
       overridable: false,
       agent_rationale: Map.get(base, :agent_rationale),
       runner_capabilities: Map.get(base, :runner_capabilities)
     }}
  end

  defp normalize_context(context) when is_list(context), do: normalize_context(Map.new(context))

  defp normalize_context(context) when is_map(context) do
    %{
      project: get_any(context, :project) || %{},
      runner_capabilities: get_any(context, :runner_capabilities),
      runner_opts: get_any(context, :runner_opts) || [],
      connector_opts: get_any(context, :connector_opts) || [],
      now: get_any(context, :now) || DateTime.utc_now(),
      run_id: get_str(context, :run_id),
      task_id: get_str(context, :task_id),
      attempt_id: get_str(context, :attempt_id),
      base_commit_sha: get_str(context, :base_commit_sha),
      candidate_commit_sha: get_str(context, :candidate_commit_sha),
      environment_digest: get_str(context, :environment_digest),
      policy_version: get_any(context, :policy_version)
    }
  end

  defp resolve_policy_version(request, ctx, project) do
    raw =
      get_any(request, :policy_version) ||
        ctx.policy_version ||
        get_any(project, :policy_version) ||
        1

    normalize_int(raw, 1)
  end

  defp extract_external_resource(request) do
    res = get_any(request, :external_resource) || get_any(request, :resource)
    if is_map(res) and map_size(res) > 0, do: res, else: nil
  end

  defp matches_allowlist_field?(cfg, singular_key, plural_key, actual) do
    single = get_str(cfg, singular_key)
    plural = get_list(cfg, plural_key)

    cond do
      is_binary(single) -> single == actual
      plural != [] -> Enum.any?(plural, &(to_string(&1) == actual))
      true -> false
    end
  end

  defp matches_allowed_paths?(cfg, normalized_path) do
    allowed_paths = get_list(cfg, :allowed_paths)

    if allowed_paths == [] do
      true
    else
      Enum.any?(allowed_paths, fn prefix ->
        prefix_str = to_string(prefix)
        String.starts_with?(normalized_path, prefix_str)
      end)
    end
  end

  defp clamp_ttl(val) when is_integer(val) do
    val |> max(@min_ttl_sec) |> min(@max_ttl_sec)
  end

  defp clamp_ttl(_), do: @default_ttl_sec

  defp mentions_docker?(nil), do: false

  defp mentions_docker?(val) do
    val |> to_string() |> String.downcase() |> String.contains?("docker")
  end

  defp normalize_profile(nil), do: @default_profile
  defp normalize_profile(atom) when is_atom(atom), do: Atom.to_string(atom)
  defp normalize_profile(str) when is_binary(str), do: String.trim(str)
  defp normalize_profile(other), do: inspect(other)

  defp mount_path_string(item) when is_binary(item), do: item

  defp mount_path_string(item) when is_map(item) do
    get_str(item, :host_path) || get_str(item, :source) || get_str(item, :path) || ""
  end

  defp mount_path_string(_), do: ""

  defp forbidden_host_path?(path) when is_binary(path) do
    down = String.downcase(path)
    Enum.any?(@forbidden_host_path_fragments, &String.contains?(down, String.downcase(&1)))
  end

  defp extract_env_keys(env) when is_map(env), do: env |> Map.keys() |> Enum.map(&to_string/1)

  defp extract_env_keys(env) when is_list(env) do
    Enum.flat_map(env, fn
      {k, _v} -> [to_string(k)]
      k when is_binary(k) -> [k]
      _ -> []
    end)
  end

  defp extract_env_keys(_), do: []

  defp forbidden_env_key?(key) when is_binary(key) do
    Enum.any?(@forbidden_env_patterns, &Regex.match?(&1, key))
  end

  defp merge_limits(defaults, overrides) when is_map(overrides) do
    Enum.reduce(Map.keys(defaults), defaults, fn key, acc ->
      case get_any(overrides, key) do
        nil -> acc
        val -> Map.put(acc, key, val)
      end
    end)
  end

  defp merge_limits(defaults, _), do: defaults

  defp get_list_from_project(project, key, json_key) when is_map(project) do
    case get_any(project, key) do
      list when is_list(list) ->
        list

      _ ->
        case get_any(project, json_key) do
          list when is_list(list) ->
            list

          json when is_binary(json) ->
            case Jason.decode(json) do
              {:ok, list} when is_list(list) -> list
              _ -> []
            end

          _ ->
            []
        end
    end
  end

  defp get_list_from_project(_, _, _), do: []

  defp get_map(map, key, json_key) when is_map(map) do
    case get_any(map, key) do
      m when is_map(m) ->
        m

      _ ->
        case get_any(map, json_key) do
          m when is_map(m) ->
            m

          json when is_binary(json) ->
            case Jason.decode(json) do
              {:ok, m} when is_map(m) -> m
              _ -> %{}
            end

          _ ->
            %{}
        end
    end
  end

  defp get_map(_, _, _), do: %{}

  defp get_list(map, key) when is_map(map) do
    case get_any(map, key) do
      list when is_list(list) -> list
      _ -> []
    end
  end

  defp get_list(_, _), do: []

  defp get_str(map, key) when is_map(map) do
    case get_any(map, key) do
      s when is_binary(s) ->
        trimmed = String.trim(s)
        if trimmed == "", do: nil, else: trimmed

      _ ->
        nil
    end
  end

  defp get_str(_, _), do: nil

  defp get_any(map, key) when is_map(map) and is_atom(key) do
    case Map.fetch(map, key) do
      {:ok, v} when not is_nil(v) -> v
      _ -> Map.get(map, Atom.to_string(key))
    end
  end

  defp get_any(_, _), do: nil

  defp truthy?(true), do: true
  defp truthy?(1), do: true
  defp truthy?("true"), do: true
  defp truthy?(_), do: false

  defp normalize_int(val, _default) when is_integer(val) and val >= 1, do: val
  defp normalize_int(_, default), do: default

  defp normalize_sha_or_nil(sha) when is_binary(sha), do: sha |> String.trim() |> String.downcase()
  defp normalize_sha_or_nil(_), do: nil

  defp normalize_atom_keys(map) when is_map(map) do
    allowed_keys =
      %CapabilityReport{}
      |> Map.from_struct()
      |> Map.keys()
      |> Map.new(fn k -> {Atom.to_string(k), k} end)

    Enum.reduce(map, %{}, fn
      {k, v}, acc when is_atom(k) ->
        if Map.has_key?(%CapabilityReport{}, k), do: Map.put(acc, k, v), else: acc

      {k, v}, acc when is_binary(k) ->
        case Map.fetch(allowed_keys, k) do
          {:ok, atom_key} -> Map.put(acc, atom_key, v)
          :error -> acc
        end

      _, acc ->
        acc
    end)
  end

  defp canonicalize(%DateTime{} = dt), do: DateTime.to_iso8601(dt)
  defp canonicalize(%_{} = struct), do: struct |> Map.from_struct() |> canonicalize()

  defp canonicalize(map) when is_map(map) do
    pairs =
      map
      |> Enum.map(fn {k, v} -> {to_string(k), canonicalize(v)} end)
      |> Enum.sort_by(&elem(&1, 0))

    Jason.OrderedObject.new(pairs)
  end

  defp canonicalize(list) when is_list(list), do: Enum.map(list, &canonicalize/1)
  defp canonicalize(atom) when is_atom(atom) and not is_boolean(atom) and not is_nil(atom), do: Atom.to_string(atom)
  defp canonicalize(other), do: other

  defp sha256_hex(binary), do: :crypto.hash(:sha256, binary) |> Base.encode16(case: :lower)
end
