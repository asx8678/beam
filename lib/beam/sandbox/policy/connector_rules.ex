defmodule Beam.Sandbox.Policy.ConnectorRules do
  @moduledoc false
  alias Beam.Sandbox.Policy.Evaluation
  alias Beam.Connectors.Source
  alias Beam.Connectors.Source.FetchDescription
  alias Beam.Sandbox.Runner.CapabilityReport
  @default_profile "ex_sandbox_bwrap_offline"
  @default_ttl_sec 300
  @min_ttl_sec 30
  @max_ttl_sec 900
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
  @max_symlink_hops 40

  alias Beam.Sandbox.Policy.PolicyDecision

  def check_connector_permitted(project, spec, base) do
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

  def describe_via_connector(spec, connector_opts, base) do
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

  def blocked(base, policy_rule, reason, remediation) do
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

  def normalize_context(context) when is_list(context), do: normalize_context(Map.new(context))

  def normalize_context(context) when is_map(context) do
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
      policy_version: get_any(context, :policy_version),
      allowed_host_roots: get_any(context, :allowed_host_roots)
    }
  end

  def resolve_policy_version(_request, ctx, project) do
    # Authoritative server-side project policy_version; never accept caller request override
    raw =
      get_any(project, :policy_version) ||
        ctx.policy_version ||
        1

    normalize_int(raw, 1)
  end

  def extract_external_resource(request) do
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
        prefix_str = prefix |> to_string() |> String.trim()

        cond do
          prefix_str == "" ->
            false

          prefix_str == "/" ->
            String.starts_with?(normalized_path, "/")

          String.ends_with?(prefix_str, "/") ->
            String.starts_with?(normalized_path, prefix_str)

          true ->
            normalized_path == prefix_str or
              String.starts_with?(normalized_path, prefix_str <> "/")
        end
      end)
    end
  end

  def clamp_ttl(val) when is_integer(val) do
    val |> max(@min_ttl_sec) |> min(@max_ttl_sec)
  end

  def clamp_ttl(_), do: @default_ttl_sec

  def mentions_docker?(nil), do: false

  def mentions_docker?(val) do
    val |> to_string() |> String.downcase() |> String.contains?("docker")
  end

  def normalize_profile(nil), do: @default_profile

  def normalize_profile(atom) when is_atom(atom), do: Atom.to_string(atom)

  def normalize_profile(str) when is_binary(str), do: String.trim(str)

  def normalize_profile(other), do: inspect(other)

  def mount_path_string(item) when is_binary(item), do: item

  def mount_path_string(item) when is_map(item) do
    get_str(item, :host_path) || get_str(item, :source) || get_str(item, :path) || ""
  end

  def mount_path_string(_), do: ""

  def extract_pinned_input_host_path(item) when is_map(item) do
    case mount_path_string(item) do
      "" -> []
      path -> [path]
    end
  end

  def extract_pinned_input_host_path(item) when is_binary(item) do
    trimmed = String.trim(item)

    if trimmed != "" and
         (String.starts_with?(trimmed, ["/", "~/", "$HOME", "./", "../"]) or
            Evaluation.forbidden_host_path?(trimmed)) do
      [trimmed]
    else
      []
    end
  end

  def extract_pinned_input_host_path(_), do: []

  def host_mount_opts(ctx) do
    proj_roots =
      ctx.project
      |> get_map(:sandbox_profile, :sandbox_profile_json)
      |> get_list(:allowed_host_roots)

    roots =
      cond do
        is_list(ctx.allowed_host_roots) and ctx.allowed_host_roots != [] ->
          ctx.allowed_host_roots

        proj_roots != [] ->
          proj_roots

        true ->
          nil
      end

    if roots, do: [allowed_host_roots: roots], else: []
  end

  def allowed_host_roots(opts) do
    explicit =
      Keyword.get(opts, :allowed_host_roots) ||
        Application.get_env(:beam, :sandbox_allowed_host_roots)

    raw_roots =
      if is_list(explicit) and explicit != [] do
        explicit
      else
        state_dir = Application.get_env(:beam, :state_dir) || System.get_env("BEAM_STATE_DIR")
        data_dir = Application.get_env(:beam, :data_dir)

        [
          System.tmp_dir!(),
          "/tmp",
          "/var/tmp",
          Source.default_fixtures_dir(),
          data_dir,
          if(is_binary(state_dir) and state_dir != "", do: Path.join(state_dir, "worktrees")),
          if(is_binary(state_dir) and state_dir != "", do: Path.join(state_dir, "snapshots"))
        ]
      end

    raw_roots
    |> Enum.filter(&(is_binary(&1) and String.trim(&1) != ""))
    |> Enum.flat_map(fn root ->
      case canonicalize_host_path(root) do
        {:ok, canon} -> [canon]
        _ -> [Path.expand(root)]
      end
    end)
    |> Enum.uniq()
  end

  def within_allowed_host_roots?(canonical_path, roots) do
    Enum.any?(roots, fn root ->
      trimmed_root = String.trim_trailing(root, "/")

      trimmed_root != "" and
        (canonical_path == trimmed_root or
           String.starts_with?(canonical_path, trimmed_root <> "/"))
    end)
  end

  def forbidden_state_dir_root_path?(canonical_path) do
    case Application.get_env(:beam, :state_dir) || System.get_env("BEAM_STATE_DIR") do
      dir when is_binary(dir) and dir != "" ->
        canon_state =
          case canonicalize_host_path(dir) do
            {:ok, c} -> String.trim_trailing(c, "/")
            _ -> String.trim_trailing(Path.expand(dir), "/")
          end

        in_state? =
          canonical_path == canon_state or String.starts_with?(canonical_path, canon_state <> "/")

        allowed_sub? =
          String.starts_with?(canonical_path, canon_state <> "/worktrees/") or
            String.starts_with?(canonical_path, canon_state <> "/snapshots/")

        in_state? and not allowed_sub?

      _ ->
        false
    end
  end

  # Resolves an absolute host path component-by-component without lexical `..`
  # pre-expansion so intermediate symlinks cannot disguise escapes.

  def canonicalize_host_path(path) when is_binary(path) do
    raw_segments =
      path
      |> String.replace("\\", "/")
      |> String.split("/", trim: true)

    resolve_host_segments("/", raw_segments, 0)
  end

  defp resolve_host_segments(_current, _segments, hops) when hops > @max_symlink_hops do
    {:error, :symlink_loop}
  end

  defp resolve_host_segments(current, [], _hops), do: {:ok, current}

  defp resolve_host_segments(current, ["." | rest], hops) do
    resolve_host_segments(current, rest, hops)
  end

  defp resolve_host_segments(current, [".." | rest], hops) do
    resolve_host_segments(Path.dirname(current), rest, hops)
  end

  defp resolve_host_segments(current, [seg | rest], hops) do
    candidate = if current == "/", do: "/" <> seg, else: current <> "/" <> seg

    case File.lstat(candidate) do
      {:ok, %File.Stat{type: :symlink}} ->
        case File.read_link(candidate) do
          {:ok, target} ->
            target_segments =
              target
              |> String.replace("\\", "/")
              |> String.split("/", trim: true)

            if Path.type(target) == :absolute do
              resolve_host_segments("/", target_segments ++ rest, hops + 1)
            else
              resolve_host_segments(current, target_segments ++ rest, hops + 1)
            end

          {:error, reason} ->
            {:error, {:symlink_unreadable, reason}}
        end

      {:ok, _stat} ->
        resolve_host_segments(candidate, rest, hops)

      {:error, :enoent} ->
        resolve_host_segments(candidate, rest, hops)

      {:error, _other} ->
        resolve_host_segments(candidate, rest, hops)
    end
  end

  def safe_user_home do
    System.user_home()
  rescue
    _ -> nil
  end

  def extract_env_keys(env) when is_map(env), do: env |> Map.keys() |> Enum.map(&to_string/1)

  def extract_env_keys(env) when is_list(env) do
    Enum.flat_map(env, fn
      {k, _v} -> [to_string(k)]
      k when is_binary(k) -> [k]
      _ -> []
    end)
  end

  def extract_env_keys(_), do: []

  def forbidden_env_key?(key) when is_binary(key) do
    Enum.any?(@forbidden_env_patterns, &Regex.match?(&1, key))
  end

  def merge_limits(defaults, overrides) when is_map(overrides) do
    Enum.reduce(Map.keys(defaults), defaults, fn key, acc ->
      case get_any(overrides, key) do
        nil -> acc
        val -> Map.put(acc, key, val)
      end
    end)
  end

  def merge_limits(defaults, _), do: defaults

  def get_list_from_project(project, key, json_key) when is_map(project) do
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

  def get_list_from_project(_, _, _), do: []

  def get_map(map, key, json_key) when is_map(map) do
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

  def get_map(_, _, _), do: %{}

  def get_list(map, key) when is_map(map) do
    case get_any(map, key) do
      list when is_list(list) -> list
      _ -> []
    end
  end

  def get_list(_, _), do: []

  def get_str(map, key) when is_map(map) do
    case get_any(map, key) do
      s when is_binary(s) ->
        trimmed = String.trim(s)
        if trimmed == "", do: nil, else: trimmed

      _ ->
        nil
    end
  end

  def get_str(_, _), do: nil

  def get_any(map, key) when is_map(map) and is_atom(key) do
    case Map.fetch(map, key) do
      {:ok, v} when not is_nil(v) -> v
      _ -> Map.get(map, Atom.to_string(key))
    end
  end

  def get_any(_, _), do: nil

  def truthy?(true), do: true

  def truthy?(1), do: true

  def truthy?("true"), do: true

  def truthy?(_), do: false

  def normalize_int(val, _default) when is_integer(val) and val >= 1, do: val

  def normalize_int(_, default), do: default

  def normalize_sha_or_nil(sha) when is_binary(sha),
    do: sha |> String.trim() |> String.downcase()

  def normalize_sha_or_nil(_), do: nil

  def normalize_atom_keys(map) when is_map(map) do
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

  def canonicalize(%DateTime{} = dt), do: DateTime.to_iso8601(dt)

  def canonicalize(%_{} = struct), do: struct |> Map.from_struct() |> canonicalize()

  def canonicalize(map) when is_map(map) do
    pairs =
      map
      |> Enum.map(fn {k, v} -> {to_string(k), canonicalize(v)} end)
      |> Enum.sort_by(&elem(&1, 0))

    Jason.OrderedObject.new(pairs)
  end

  def canonicalize(list) when is_list(list), do: Enum.map(list, &canonicalize/1)

  def canonicalize(atom) when is_atom(atom) and not is_boolean(atom) and not is_nil(atom),
    do: Atom.to_string(atom)

  def canonicalize(other), do: other

  def sha256_hex(binary), do: :crypto.hash(:sha256, binary) |> Base.encode16(case: :lower)
end
