defmodule Beam.Sandbox.Policy.Evaluation do
  @moduledoc false
  alias Beam.Sandbox.Policy.CheckRules
  alias Beam.Sandbox.Policy.ConnectorRules
  @default_profile "ex_sandbox_bwrap_offline"
  @default_limits %{
    wall_timeout_sec: 120,
    cpu_millicores: 2_000,
    memory_mb: 2_048,
    max_pids: 256,
    max_output_bytes: 262_144
  }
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
  @forbidden_host_path_fragments [
    "docker.sock",
    "/.ssh",
    "/.aws",
    "/.gnupg",
    "/.kube",
    "/.config/kiro",
    "/.netrc",
    "/etc/shadow",
    "/etc/passwd",
    "/etc/sudoers",
    "operator.token",
    "secret_key_base",
    ".beam_state",
    "$HOME",
    "~/"
  ]
  @forbidden_host_prefixes [
    "/etc",
    "/proc",
    "/sys",
    "/dev",
    "/root",
    "/var/run",
    "/private/etc",
    "/private/var/run"
  ]
  @sha256_regex ~r/\A[0-9a-fA-F]{64}\z/
  @prod_env_names MapSet.new(["prod", "production", "live", "prd"])
  @prod_url_regex ~r/(^|[\/\.:_-])(prod|production|live-db|prod-db|rds\.amazonaws\.com)([\/\.:_-]|$)/i

  def default_profile, do: @default_profile

  def default_limits, do: @default_limits

  def evaluate(request, context \\ %{}) when is_map(request) do
    ctx = ConnectorRules.normalize_context(context)
    project = ctx.project

    policy_version =
      ConnectorRules.resolve_policy_version(request, ctx, project)

    check_name = ConnectorRules.get_str(request, :check_name)

    agent_rationale =
      ConnectorRules.get_str(request, :agent_rationale) ||
        ConnectorRules.get_str(request, :purpose) || ""

    base = %{
      check_name: check_name,
      policy_version: policy_version,
      agent_rationale: agent_rationale,
      profile: @default_profile
    }

    with :ok <- check_not_docker(request, project, base),
         :ok <- check_not_production(request, base),
         :ok <- check_not_destructive(request, base),
         :ok <- check_no_direct_credentials_or_host_secrets(request, ctx, base),
         :ok <- check_no_unrestricted_internet(request, base),
         {:ok, registered_check} <- lookup_registered_check(request, project, base),
         :ok <-
           CheckRules.check_profile_allowed(request, registered_check, base),
         {:ok, commits} <- CheckRules.validate_run_commits(request, ctx, base),
         {:ok, limits} <-
           CheckRules.resolve_and_validate_limits(
             request,
             registered_check,
             project,
             base
           ),
         {:ok, cap_report} <- CheckRules.verify_linux_isolation(ctx, base) do
      case ConnectorRules.extract_external_resource(request) do
        nil ->
          CheckRules.evaluate_automatic(
            request,
            ctx,
            registered_check,
            commits,
            limits,
            cap_report,
            base
          )

        external_req ->
          CheckRules.evaluate_external_exception(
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

  def compute_composite_binding_digest(params) when is_map(params) do
    canonical_map = %{
      "commit_sha" =>
        ConnectorRules.normalize_sha_or_nil(ConnectorRules.get_any(params, :commit_sha)),
      "inputs_digest" => ConnectorRules.get_any(params, :inputs_digest),
      "check_digest" => ConnectorRules.get_any(params, :check_digest),
      "frozen_reproducer_digest" => ConnectorRules.get_any(params, :frozen_reproducer_digest),
      "environment_digest" => ConnectorRules.get_any(params, :environment_digest),
      "policy_version" =>
        ConnectorRules.normalize_int(
          ConnectorRules.get_any(params, :policy_version),
          1
        )
    }

    canonical_map
    |> canonical_json()
    |> ConnectorRules.sha256_hex()
  end

  def compute_request_binding_digest(params) when is_map(params) do
    canonical_map = %{
      "run_id" => ConnectorRules.get_any(params, :run_id),
      "task_id" => ConnectorRules.get_any(params, :task_id),
      "attempt_id" => ConnectorRules.get_any(params, :attempt_id),
      "check_name" => ConnectorRules.get_any(params, :check_name),
      "base_commit_sha" =>
        ConnectorRules.normalize_sha_or_nil(ConnectorRules.get_any(params, :base_commit_sha)),
      "candidate_commit_sha" =>
        ConnectorRules.normalize_sha_or_nil(ConnectorRules.get_any(params, :candidate_commit_sha)),
      "target_revision_sha" =>
        ConnectorRules.normalize_sha_or_nil(ConnectorRules.get_any(params, :target_revision_sha)),
      "inputs_digest" => ConnectorRules.get_any(params, :inputs_digest),
      "policy_version" =>
        ConnectorRules.normalize_int(
          ConnectorRules.get_any(params, :policy_version),
          1
        ),
      "runner_profile" => ConnectorRules.get_any(params, :runner_profile) || @default_profile,
      "action_type" => ConnectorRules.get_any(params, :action_type),
      "resource_canonical" => ConnectorRules.get_any(params, :resource_canonical)
    }

    canonical_map
    |> canonical_json()
    |> ConnectorRules.sha256_hex()
  end

  def compute_inputs_digest(inputs) do
    normalized =
      case inputs do
        list when is_list(list) ->
          list
          |> Enum.map(&ConnectorRules.canonicalize/1)
          |> Enum.sort_by(&Jason.encode!/1)

        other ->
          ConnectorRules.canonicalize(other)
      end

    normalized
    |> Jason.encode!()
    |> ConnectorRules.sha256_hex()
  end

  def compute_check_digest(check) when is_map(check) do
    %{
      "name" => ConnectorRules.get_str(check, :name),
      "command" => ConnectorRules.get_any(check, :command),
      "runner_profile" =>
        ConnectorRules.normalize_profile(ConnectorRules.get_any(check, :runner_profile)),
      "preapproved_offline" =>
        ConnectorRules.truthy?(ConnectorRules.get_any(check, :preapproved_offline)),
      "limits" => ConnectorRules.get_any(check, :limits) || %{}
    }
    |> canonical_json()
    |> ConnectorRules.sha256_hex()
  end

  def valid_commit_sha?(sha) when is_binary(sha) do
    Regex.match?(@sha_regex, String.trim(sha))
  end

  def valid_commit_sha?(_), do: false

  def canonical_json(term) do
    term
    |> ConnectorRules.canonicalize()
    |> Jason.encode!()
  end

  def validate_host_mount_path(path, opts \\ [])

  def validate_host_mount_path(path, opts) when is_binary(path) do
    trimmed = String.trim(path)

    cond do
      trimmed == "" ->
        {:error, :empty_host_mount_path}

      String.contains?(trimmed, "\0") ->
        {:error, :null_byte_in_host_mount_path}

      forbidden_host_path?(trimmed) ->
        {:error, {:forbidden_host_path, trimmed}}

      not String.starts_with?(trimmed, "/") ->
        {:error, {:relative_host_mount_path, trimmed}}

      true ->
        case ConnectorRules.canonicalize_host_path(trimmed) do
          {:error, reason} ->
            {:error, reason}

          {:ok, canonical} ->
            cond do
              forbidden_host_path?(canonical) ->
                {:error, {:forbidden_host_path, canonical}}

              ConnectorRules.forbidden_state_dir_root_path?(canonical) ->
                {:error, {:forbidden_state_dir_path, canonical}}

              not ConnectorRules.within_allowed_host_roots?(
                canonical,
                ConnectorRules.allowed_host_roots(opts)
              ) ->
                {:error, {:host_path_outside_allowlist, canonical}}

              true ->
                {:ok, canonical}
            end
        end
    end
  end

  def validate_host_mount_path(_, _opts), do: {:error, :invalid_host_mount_path}

  def forbidden_host_path?(path) when is_binary(path) do
    down = String.downcase(path)
    home = ConnectorRules.safe_user_home()

    Enum.any?(@forbidden_host_path_fragments, &String.contains?(down, String.downcase(&1))) or
      Enum.any?(@forbidden_host_prefixes, fn prefix ->
        down == prefix or String.starts_with?(down, prefix <> "/")
      end) or
      (is_binary(home) and down == String.downcase(home))
  end

  def forbidden_host_path?(_), do: true

  def valid_sha256?(sha) when is_binary(sha), do: Regex.match?(@sha256_regex, String.trim(sha))

  def valid_sha256?(_), do: false

  # ---------------------------------------------------------------------------
  # Fail-Closed Block Rules (Strict Precedence Order, Zero Override)
  # ---------------------------------------------------------------------------

  defp check_not_docker(request, project, base) do
    req_profile =
      ConnectorRules.get_any(request, :runner_profile) ||
        ConnectorRules.get_any(request, :profile)

    req_mech =
      ConnectorRules.get_any(request, :mechanism) ||
        ConnectorRules.get_any(request, :backend)

    proj_profile =
      project
      |> ConnectorRules.get_map(:sandbox_profile, :sandbox_profile_json)
      |> ConnectorRules.get_any(:profile)

    docker_requested? =
      ConnectorRules.mentions_docker?(req_profile) or
        ConnectorRules.mentions_docker?(req_mech) or
        ConnectorRules.mentions_docker?(proj_profile)

    if docker_requested? do
      ConnectorRules.blocked(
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
      (ConnectorRules.get_str(request, :target_env) ||
         ConnectorRules.get_str(request, :environment) || "")
      |> String.downcase()

    resource = ConnectorRules.extract_external_resource(request) || %{}

    res_env =
      (ConnectorRules.get_str(resource, :environment) ||
         ConnectorRules.get_str(resource, :target_env) || "")
      |> String.downcase()

    urls_and_targets =
      [
        ConnectorRules.get_str(request, :target_url),
        ConnectorRules.get_str(request, :database_url),
        ConnectorRules.get_str(request, :service_url),
        ConnectorRules.get_str(request, :endpoint),
        ConnectorRules.get_str(resource, :url),
        ConnectorRules.get_str(resource, :endpoint),
        ConnectorRules.get_str(resource, :repository),
        ConnectorRules.get_str(resource, :path)
      ]
      |> Enum.reject(&is_nil/1)

    is_prod? =
      ConnectorRules.truthy?(ConnectorRules.get_any(request, :production_access)) or
        ConnectorRules.truthy?(ConnectorRules.get_any(request, :prod_access)) or
        ConnectorRules.truthy?(ConnectorRules.get_any(resource, :production)) or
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
            ConnectorRules.get_str(request, :target_url),
            ConnectorRules.get_str(request, :database_url),
            ConnectorRules.get_str(request, :service_url)
          ],
          fn u -> is_binary(u) and Regex.match?(@prod_url_regex, u) end
        )

    if is_prod? do
      ConnectorRules.blocked(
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
    op =
      (ConnectorRules.get_str(request, :operation) ||
         ConnectorRules.get_str(request, :action) || "")
      |> String.downcase()

    is_destructive? =
      ConnectorRules.truthy?(ConnectorRules.get_any(request, :destructive)) or
        MapSet.member?(@destructive_operations, op)

    if is_destructive? do
      ConnectorRules.blocked(
        base,
        :destructive_action_prohibited,
        "Destructive or mutating external action `#{if op == "", do: "destructive", else: op}` is strictly prohibited in test execution.",
        "Restrict test inputs to immutable read-only fixtures; code edits are permitted only inside isolated Git worktrees."
      )
    else
      :ok
    end
  end

  defp check_no_direct_credentials_or_host_secrets(request, ctx, base) do
    mount_opts = ConnectorRules.host_mount_opts(ctx)

    explicit_mounts =
      (ConnectorRules.get_list(request, :mounts) ++
         ConnectorRules.get_list(request, :host_mounts) ++
         ConnectorRules.get_list(request, :extra_mounts))
      |> Enum.map(&ConnectorRules.mount_path_string/1)
      |> Enum.reject(&(&1 == ""))

    source_and_deps =
      [
        ConnectorRules.get_str(request, :source_path),
        ConnectorRules.get_str(request, :deps_path)
      ]
      |> Enum.reject(&is_nil/1)

    fixture_host_paths =
      ConnectorRules.get_list(request, :fixtures)
      |> Enum.map(&ConnectorRules.mount_path_string/1)
      |> Enum.reject(&(&1 == ""))

    pinned_input_host_paths =
      ConnectorRules.get_list(request, :pinned_inputs)
      |> Enum.flat_map(&ConnectorRules.extract_pinned_input_host_path/1)

    all_host_paths =
      explicit_mounts ++ source_and_deps ++ fixture_host_paths ++ pinned_input_host_paths

    requested_env_keys =
      request
      |> ConnectorRules.get_any(:env)
      |> ConnectorRules.extract_env_keys()

    invalid_host_path? =
      Enum.any?(all_host_paths, fn path ->
        match?({:error, _}, validate_host_mount_path(path, mount_opts))
      end)

    direct_creds? =
      ConnectorRules.truthy?(ConnectorRules.get_any(request, :direct_credentials)) or
        ConnectorRules.truthy?(ConnectorRules.get_any(request, :pass_secrets)) or
        ConnectorRules.truthy?(ConnectorRules.get_any(request, :include_host_env)) or
        ConnectorRules.truthy?(ConnectorRules.get_any(request, :mount_home)) or
        ConnectorRules.truthy?(ConnectorRules.get_any(request, :host_sockets)) or
        not is_nil(ConnectorRules.get_any(request, :credentials)) or
        not is_nil(ConnectorRules.get_any(request, :secret_env)) or
        invalid_host_path? or
        Enum.any?(requested_env_keys, &ConnectorRules.forbidden_env_key?/1)

    if direct_creds? do
      ConnectorRules.blocked(
        base,
        :direct_credentials_or_host_secrets_prohibited,
        "Direct credentials, host secrets, unapproved host bind mounts, user home directories, and host service sockets are strictly prohibited inside test sandboxes.",
        "Keep service credentials strictly inside trusted Elixir connectors outside the sandbox, or supply a sanitized local fixture snapshot under an allowed fixture directory."
      )
    else
      :ok
    end
  end

  defp check_no_unrestricted_internet(request, base) do
    network = ConnectorRules.get_any(request, :network)
    egress_urls = ConnectorRules.get_list(request, :egress_urls)

    has_external_connector_req =
      not is_nil(ConnectorRules.extract_external_resource(request))

    network_requested? =
      ConnectorRules.truthy?(ConnectorRules.get_any(request, :allow_internet)) or
        ConnectorRules.truthy?(ConnectorRules.get_any(request, :unrestricted_internet)) or
        network in [
          :open,
          :internet,
          :unrestricted,
          :public,
          "open",
          "internet",
          "unrestricted",
          "public"
        ] or
        egress_urls != [] or
        (ConnectorRules.truthy?(ConnectorRules.get_any(request, :live_service)) and
           not has_external_connector_req)

    if network_requested? do
      ConnectorRules.blocked(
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
    ad_hoc_command = ConnectorRules.get_any(request, :ad_hoc_command)

    cond do
      not is_nil(ad_hoc_command) ->
        ConnectorRules.blocked(
          base,
          :unregistered_check,
          "Ad-hoc unregistered commands are prohibited; only project-registered checks may execute.",
          "Register the check in project setup under `named_checks` with profile `#{@default_profile}`."
        )

      is_nil(check_name) or check_name == "" ->
        ConnectorRules.blocked(
          base,
          :unregistered_check,
          "No registered `check_name` was provided in the test execution request.",
          "Specify a check name registered in the project's `named_checks` configuration."
        )

      true ->
        checks =
          ConnectorRules.get_list_from_project(
            project,
            :named_checks,
            :named_checks_json
          )

        case Enum.find(checks, fn c ->
               is_map(c) and ConnectorRules.get_str(c, :name) == check_name
             end) do
          nil ->
            ConnectorRules.blocked(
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
end
