defmodule Beam.Sandbox.Policy.CheckRules do
  @moduledoc false
  alias Beam.Sandbox.Policy.ConnectorRules
  alias Beam.Sandbox.Policy.Evaluation
  alias Beam.Connectors.Source
  alias Beam.Connectors.Source.FetchDescription
  alias Beam.Sandbox.Runner
  alias Beam.Sandbox.Runner.CapabilityReport
  @default_profile "ex_sandbox_bwrap_offline"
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

  alias Beam.Sandbox.Policy.PolicyDecision

  def check_profile_allowed(request, registered_check, base) do
    check_profile =
      ConnectorRules.normalize_profile(ConnectorRules.get_any(registered_check, :runner_profile))

    req_profile =
      case ConnectorRules.get_any(request, :runner_profile) ||
             ConnectorRules.get_any(request, :profile) do
        nil -> check_profile
        raw -> ConnectorRules.normalize_profile(raw)
      end

    if check_profile == @default_profile and req_profile == @default_profile do
      :ok
    else
      ConnectorRules.blocked(
        base,
        :unapproved_runner_profile,
        "Runner profile `#{req_profile}` (registered: `#{check_profile}`) is not permitted; only `#{@default_profile}` is approved.",
        "Configure the check to run under profile `#{@default_profile}`."
      )
    end
  end

  def validate_run_commits(request, ctx, base) do
    base_sha =
      ConnectorRules.get_str(request, :base_commit_sha) || ctx.base_commit_sha

    candidate_sha =
      ConnectorRules.get_str(request, :candidate_commit_sha) ||
        ConnectorRules.get_str(request, :commit_sha) ||
        ctx.candidate_commit_sha ||
        base_sha

    cond do
      not is_nil(base_sha) and not Evaluation.valid_commit_sha?(base_sha) ->
        ConnectorRules.blocked(
          base,
          :unpinned_revision_prohibited,
          "Base commit `#{base_sha}` is not a full immutable 40- or 64-character commit SHA.",
          "Pin an immutable full commit SHA before executing checks or requesting test access."
        )

      is_nil(candidate_sha) or not Evaluation.valid_commit_sha?(candidate_sha) ->
        ConnectorRules.blocked(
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

  def resolve_and_validate_limits(request, registered_check, project, base) do
    project_profile =
      ConnectorRules.get_map(project, :sandbox_profile, :sandbox_profile_json)

    project_caps =
      ConnectorRules.merge_limits(
        @max_project_limits,
        ConnectorRules.get_any(project_profile, :max_limits) || %{}
      )

    check_defaults =
      ConnectorRules.merge_limits(
        @default_limits,
        ConnectorRules.get_any(registered_check, :limits) || %{}
      )

    effective =
      ConnectorRules.merge_limits(
        check_defaults,
        ConnectorRules.get_any(request, :limits) || %{}
      )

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

      ConnectorRules.blocked(
        base,
        :resource_limits_exceeded,
        "Requested sandbox resource limits exceed project caps: #{details}.",
        "Reduce requested CPU, memory, PID, output, or timeout limits to fit within the project sandbox ceiling."
      )
    end
  end

  def verify_linux_isolation(ctx, base) do
    report_result =
      case ctx.runner_capabilities do
        %CapabilityReport{} = rep ->
          {:ok, rep}

        map when is_map(map) ->
          {:ok, struct(CapabilityReport, ConnectorRules.normalize_atom_keys(map))}

        nil ->
          Runner.capabilities(ctx.runner_opts)
      end

    case report_result do
      {:ok, %CapabilityReport{available?: true, status: status} = rep}
      when status in [:ok, :fake_runner] ->
        {:ok, rep}

      {:ok, %CapabilityReport{} = rep} ->
        ConnectorRules.blocked(
          Map.put(base, :runner_capabilities, Map.from_struct(rep)),
          :missing_linux_isolation,
          "Linux sandbox isolation is unavailable (#{inspect(rep.reason || rep.status)}). Direct host execution is strictly prohibited.",
          "Configure and verify a non-Docker Linux worker with ExSandbox + Bubblewrap (`bwrap`) + unprivileged namespaces + cgroups v2, or defer execution until a verified Linux worker is available."
        )

      {:error, reason} ->
        ConnectorRules.blocked(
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

  def evaluate_automatic(request, ctx, registered_check, commits, limits, cap_report, base) do
    preapproved? =
      ConnectorRules.truthy?(ConnectorRules.get_any(registered_check, :preapproved_offline))

    inputs =
      ConnectorRules.get_list(request, :pinned_inputs) ++
        ConnectorRules.get_list(request, :fixtures)

    mount_opts = ConnectorRules.host_mount_opts(ctx)

    # Prefer registered_check source/deps paths over untrusted request overrides;
    # validate whichever path is resolved against host-secret/symlink/allowlist policy.
    resolved_source_path =
      ConnectorRules.get_str(registered_check, :source_path) ||
        ConnectorRules.get_str(request, :source_path)

    resolved_deps_path =
      ConnectorRules.get_str(registered_check, :deps_path) ||
        ConnectorRules.get_str(request, :deps_path)

    invalid_registered_mount? =
      Enum.any?(
        Enum.reject([resolved_source_path, resolved_deps_path], &is_nil/1),
        fn path ->
          match?(
            {:error, _},
            Evaluation.validate_host_mount_path(path, mount_opts)
          )
        end
      )

    missing_fixture_sha? =
      Enum.any?(inputs, fn inp ->
        if is_map(inp) do
          has_host_path? = ConnectorRules.mount_path_string(inp) != ""
          sha = ConnectorRules.get_str(inp, :sha256)
          has_host_path? and not Evaluation.valid_sha256?(sha)
        else
          false
        end
      end)

    cond do
      not preapproved? ->
        ConnectorRules.blocked(
          base,
          :check_not_preapproved_offline,
          "Registered check `#{base.check_name}` is not marked `preapproved_offline: true`.",
          "Enable `preapproved_offline` for `#{base.check_name}` in project Setup after verifying its offline dependencies."
        )

      invalid_registered_mount? ->
        ConnectorRules.blocked(
          base,
          :direct_credentials_or_host_secrets_prohibited,
          "Configured source or dependency host mount path failed canonical allowlist/secret validation.",
          "Ensure source and dependency paths reside under approved non-secret snapshot or workspace roots."
        )

      Enum.any?(inputs, fn inp ->
        is_map(inp) and
            ConnectorRules.truthy?(ConnectorRules.get_any(inp, :missing))
      end) ->
        ConnectorRules.blocked(
          base,
          :missing_pinned_inputs,
          "Required local fixture input is missing and no permitted read-only connector exception was requested.",
          "Attach a sanitized local fixture snapshot or request a single pinned file via an enabled read-only connector."
        )

      missing_fixture_sha? ->
        ConnectorRules.blocked(
          base,
          :missing_fixture_sha256,
          "Every host-mounted fixture input must carry a verified 64-character SHA-256 digest.",
          "Pin and verify the fixture's SHA-256 digest before mounting it read-only into the sandbox."
        )

      true ->
        env_digest = ctx.environment_digest || cap_report.environment_digest
        check_digest = Evaluation.compute_check_digest(registered_check)
        # Always compute inputs_digest server-side (never trust caller-supplied inputs_digest)
        inputs_digest = Evaluation.compute_inputs_digest(inputs)

        composite_digest =
          Evaluation.compute_composite_binding_digest(%{
            commit_sha: commits.candidate_commit_sha,
            inputs_digest: inputs_digest,
            check_digest: check_digest,
            frozen_reproducer_digest: ConnectorRules.get_str(request, :frozen_reproducer_digest),
            environment_digest: env_digest,
            policy_version: base.policy_version
          })

        sandbox_spec = %{
          profile: @default_profile,
          network: :none,
          command: ConnectorRules.get_any(registered_check, :command),
          commit_sha: commits.candidate_commit_sha,
          read_only_mounts: %{
            source_path: resolved_source_path,
            deps_path: resolved_deps_path,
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

  def evaluate_external_exception(
        request,
        ctx,
        project,
        registered_check,
        commits,
        cap_report,
        external_req,
        base
      ) do
    operation =
      (ConnectorRules.get_str(request, :operation) ||
         ConnectorRules.get_str(external_req, :operation) || "read_file")
      |> String.downcase()

    connector_name =
      ConnectorRules.get_str(external_req, :connector) || "azure_devops"

    raw_sha =
      ConnectorRules.get_str(external_req, :commit_sha) ||
        ConnectorRules.get_str(external_req, :revision)

    raw_path = ConnectorRules.get_str(external_req, :path)

    cond do
      operation != "read_file" ->
        ConnectorRules.blocked(
          base,
          :unsupported_connector_operation,
          "Connector operation `#{operation}` is prohibited; only single-file `read_file` exceptions are permitted.",
          "Request a single pinned read-only file or attach a sanitized local snapshot."
        )

      not Evaluation.valid_commit_sha?(raw_sha) ->
        ConnectorRules.blocked(
          base,
          :mutable_external_ref_prohibited,
          "External connector reference `#{raw_sha || "nil"}` is not an immutable 40- or 64-character commit SHA (mutable branches, tags, and short SHAs are prohibited).",
          "Resolve and pin the exact full 40- or 64-character commit SHA, or attach an approved local sanitized snapshot."
        )

      true ->
        with {:ok, normalized_path} <- validate_external_path(raw_path, base),
             {:ok, spec} <-
               normalize_external_spec(
                 external_req,
                 connector_name,
                 raw_sha,
                 normalized_path,
                 base
               ),
             :ok <-
               ConnectorRules.check_connector_permitted(project, spec, base),
             {:ok, %FetchDescription{} = desc} <-
               ConnectorRules.describe_via_connector(
                 spec,
                 ctx.connector_opts,
                 base
               ) do
          ttl_sec =
            ConnectorRules.clamp_ttl(ConnectorRules.get_any(request, :ttl_sec))

          expires_at = DateTime.add(ctx.now, ttl_sec, :second)
          env_digest = ctx.environment_digest || cap_report.environment_digest
          check_digest = Evaluation.compute_check_digest(registered_check)

          inputs =
            ConnectorRules.get_list(request, :pinned_inputs) ++
              ConnectorRules.get_list(request, :fixtures)

          inputs_digest = Evaluation.compute_inputs_digest(inputs)

          binding_digest =
            Evaluation.compute_request_binding_digest(%{
              run_id: ConnectorRules.get_str(request, :run_id) || ctx.run_id,
              task_id: ConnectorRules.get_str(request, :task_id) || ctx.task_id,
              attempt_id: ConnectorRules.get_str(request, :attempt_id) || ctx.attempt_id,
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
        ConnectorRules.blocked(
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
      organization: ConnectorRules.get_str(external_req, :organization),
      project: ConnectorRules.get_str(external_req, :project),
      repository: ConnectorRules.get_str(external_req, :repository),
      commit_sha: raw_sha,
      path: normalized_path,
      expected_format: ConnectorRules.get_any(external_req, :expected_format),
      max_bytes: ConnectorRules.get_any(external_req, :max_bytes)
    }

    case Source.normalize_spec(spec_input) do
      {:ok, spec} ->
        {:ok, spec}

      {:error, reason} ->
        ConnectorRules.blocked(
          base,
          :invalid_connector_request,
          "External connector request failed validation (#{inspect(reason)}).",
          "Supply valid organization, project, repository, full commit SHA, and file path fields."
        )
    end
  end
end
