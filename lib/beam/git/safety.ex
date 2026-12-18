defmodule Beam.Git.Safety.Decision do
  @moduledoc """
  Structured outcome from `Beam.Git.Safety.evaluate/2`.
  """

  defstruct [
    :allowed,
    :delivery_mode,
    :blocker_code,
    :target_branch,
    :local_branch,
    :pr_automation_reaches_prod,
    :message,
    :remediation,
    matched_patterns: []
  ]

  @type delivery_mode :: :remote_draft_pr | :local_branch_only | :blocked

  @type t :: %__MODULE__{
          allowed: boolean(),
          delivery_mode: delivery_mode(),
          blocker_code: atom() | nil,
          target_branch: String.t() | nil,
          local_branch: String.t() | nil,
          pr_automation_reaches_prod: String.t(),
          message: String.t(),
          remediation: String.t() | nil,
          matched_patterns: [String.t()]
        }
end

defmodule Beam.Git.Safety do
  @moduledoc """
  Pure fail-safe pre-push production-reachability safety evaluator.

  Before any remote push or draft PR publication:
  1. Unconditionally blocks when `read_only_mode` is enabled (`true` or `1`).
  2. Requires draft-only PR delivery (`draft != false`).
  3. Checks `pr_automation_reaches_prod`:
     - Only explicit `"no"` / `:no` permits remote push.
     - `"unknown"`, `"yes"`, `nil`, or any unrecognized value blocks remote push
       and defaults to local branch delivery (`refs/heads/<prefix><slug>`).
  4. Enforces `safe_publish_branch_prefix` (default `"beam/"`).
  5. Enforces `production_branch_patterns_json` (default
     `["main","master","prod/*","release/*"]`), failing closed on invalid JSON.
  """

  alias Beam.Git.Safety.Decision

  @default_prefix "beam/"
  @mandatory_protected_patterns ["main", "master", "prod*", "production*", "release/*"]
  @default_patterns @mandatory_protected_patterns
  @invalid_branch_chars_regex ~r/[\s~^:?*\[\\\x00-\x1f\x7f]/

  @doc """
  Evaluates whether pushing `target_branch` and opening a draft PR is safe
  under `policy` (project map/struct/keyword) and `publish_params`.

  Returns:
  - `{:ok, %Decision{allowed: true, delivery_mode: :remote_draft_pr, ...}}`
  - `{:error, blocker_code, %Decision{allowed: false, delivery_mode: :local_branch_only | :blocked, ...}}`
  """
  @spec evaluate(map() | keyword(), map() | keyword()) ::
          {:ok, Decision.t()} | {:error, atom(), Decision.t()}
  def evaluate(policy, publish_params \\ %{}) do
    pol = to_string_map(policy)
    params = to_string_map(publish_params)

    read_only? = truthy?(Map.get(params, "read_only_mode") || Map.get(pol, "read_only_mode"))
    draft? = Map.get(params, "draft", true) != false
    reachability = normalize_reachability(Map.get(pol, "pr_automation_reaches_prod"))
    prefix = normalize_prefix(Map.get(pol, "safe_publish_branch_prefix"))
    raw_target = Map.get(params, "target_branch") || Map.get(params, "head_branch") || ""
    target_branch = strip_heads_prefix(raw_target)
    run_slug = compute_run_slug(params, target_branch, prefix)
    local_branch = safe_local_branch(prefix || @default_prefix, run_slug)

    cond do
      read_only? ->
        blocked(
          :read_only_mode,
          :blocked,
          target_branch,
          nil,
          reachability,
          "Remote push and branch publishing are forbidden in read-only review mode.",
          "Inspect findings in Review without modifying remote or local release branches."
        )

      not draft? ->
        blocked(
          :draft_pr_required,
          :local_branch_only,
          target_branch,
          local_branch,
          reachability,
          "Only draft pull requests may be published automatically.",
          "Deliver to local branch #{local_branch} or switch delivery to draft PR."
        )

      reachability == "yes" ->
        blocked(
          :production_automation_reaches_prod,
          :local_branch_only,
          target_branch,
          local_branch,
          reachability,
          "Project declares PR/branch automation can reach production; remote push is blocked.",
          "Deliver locally to #{local_branch} and review manually before any remote push."
        )

      reachability != "no" ->
        blocked(
          :production_reachability_uncertain,
          :local_branch_only,
          target_branch,
          local_branch,
          reachability,
          "Production reachability of PR/branch automation is #{reachability}; defaulting fail-safe to local branch delivery.",
          "Deliver locally to #{local_branch}, or verify CI/CD safety and explicitly set pr_automation_reaches_prod to \"no\" in Setup."
        )

      is_nil(prefix) ->
        blocked(
          :invalid_safe_branch_prefix,
          :local_branch_only,
          target_branch,
          local_branch,
          reachability,
          "Project safe_publish_branch_prefix is empty or invalid.",
          "Configure a non-empty safe publish branch prefix (for example \"beam/\")."
        )

      not valid_branch_name?(target_branch) ->
        blocked(
          :invalid_target_branch,
          :local_branch_only,
          target_branch,
          local_branch,
          reachability,
          "Target branch #{inspect(target_branch)} is empty or contains invalid Git ref characters.",
          "Use a valid safe branch name under #{prefix} or deliver locally to #{local_branch}."
        )

      not has_safe_prefix?(target_branch, prefix) ->
        blocked(
          :unsafe_branch_prefix,
          :local_branch_only,
          target_branch,
          local_branch,
          reachability,
          "Target branch #{inspect(target_branch)} does not start with required safe prefix #{inspect(prefix)}.",
          "Publish to a branch under #{prefix} or deliver locally to #{local_branch}."
        )

      true ->
        case parse_patterns(
               Map.get(pol, "production_branch_patterns_json") ||
                 Map.get(pol, "production_branch_patterns")
             ) do
          {:error, :invalid_patterns} ->
            blocked(
              :invalid_production_branch_patterns,
              :local_branch_only,
              target_branch,
              local_branch,
              reachability,
              "Project production_branch_patterns_json is invalid JSON; failing closed.",
              "Fix production_branch_patterns_json in Setup or deliver locally to #{local_branch}."
            )

          {:ok, patterns} ->
            matched = Enum.filter(patterns, &matches_pattern?(target_branch, &1))

            if matched != [] do
              {:error, :protected_branch_pattern,
               %Decision{
                 allowed: false,
                 delivery_mode: :local_branch_only,
                 blocker_code: :protected_branch_pattern,
                 target_branch: target_branch,
                 local_branch: local_branch,
                 pr_automation_reaches_prod: reachability,
                 matched_patterns: matched,
                 message:
                   "Target branch #{inspect(target_branch)} matches protected/production pattern(s): #{Enum.join(matched, ", ")}.",
                 remediation:
                   "Choose a non-production branch under #{prefix} or deliver locally to #{local_branch}."
               }}
            else
              {:ok,
               %Decision{
                 allowed: true,
                 delivery_mode: :remote_draft_pr,
                 blocker_code: nil,
                 target_branch: target_branch,
                 local_branch: local_branch,
                 pr_automation_reaches_prod: reachability,
                 matched_patterns: [],
                 message:
                   "Remote draft PR push to #{target_branch} passed production-reachability safety checks.",
                 remediation: nil
               }}
            end
        end
    end
  end

  @doc """
  Alias for `evaluate/2`.
  """
  @spec check_publish(map() | keyword(), map() | keyword()) ::
          {:ok, Decision.t()} | {:error, atom(), Decision.t()}
  def check_publish(policy, publish_params \\ %{}), do: evaluate(policy, publish_params)

  @doc """
  Computes the safe local branch delivery ref `refs/heads/<prefix><slug>`.
  """
  @spec safe_local_branch(String.t(), String.t()) :: String.t()
  def safe_local_branch(prefix \\ @default_prefix, slug) when is_binary(slug) do
    clean_prefix = normalize_prefix(prefix) || @default_prefix

    clean_slug =
      slug
      |> String.downcase()
      |> String.replace(~r/[^a-z0-9._-]+/, "-")
      |> String.trim("-")
      |> case do
        "" -> "candidate"
        s -> s
      end

    "refs/heads/#{clean_prefix}#{clean_slug}"
  end

  @doc """
  Parses `production_branch_patterns_json` (JSON string or list of strings) and
  always merges mandatory baseline protected patterns (`main`, `master`,
  `prod*`, `production*`, `release/*`) so an empty list `\"[]\"` can never
  disable baseline protected-branch enforcement.

  Returns `{:error, :invalid_patterns}` on malformed JSON.
  """
  @spec parse_patterns(nil | String.t() | [String.t()]) ::
          {:ok, [String.t()]} | {:error, :invalid_patterns}
  def parse_patterns(nil), do: {:ok, @default_patterns}

  def parse_patterns(list) when is_list(list) do
    if Enum.all?(list, &is_binary/1) do
      cleaned = list |> Enum.map(&String.trim/1) |> Enum.reject(&(&1 == ""))
      {:ok, Enum.uniq(cleaned ++ @mandatory_protected_patterns)}
    else
      {:error, :invalid_patterns}
    end
  end

  def parse_patterns(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> parse_patterns(list)
      _ -> {:error, :invalid_patterns}
    end
  end

  def parse_patterns(_), do: {:error, :invalid_patterns}

  @doc """
  Matches `branch_name` (without `refs/heads/`) against a Git branch glob
  pattern (`*` matches any non-slash chars or full suffix after `/`, `**`
  matches across `/`, `?` matches a single char).
  """
  @spec matches_pattern?(String.t(), String.t()) :: boolean()
  def matches_pattern?(branch_name, pattern)
      when is_binary(branch_name) and is_binary(pattern) do
    branch = strip_heads_prefix(branch_name)
    pat = strip_heads_prefix(String.trim(pattern))

    if pat == "" or branch == "" do
      false
    else
      regex = glob_to_regex(pat)
      Regex.match?(regex, branch)
    end
  end

  def matches_pattern?(_, _), do: false

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp blocked(code, mode, target_branch, local_branch, reachability, msg, remediation) do
    {:error, code,
     %Decision{
       allowed: false,
       delivery_mode: mode,
       blocker_code: code,
       target_branch: target_branch,
       local_branch: local_branch,
       pr_automation_reaches_prod: reachability,
       message: msg,
       remediation: remediation
     }}
  end

  defp glob_to_regex(pattern) do
    # Convert glob syntax (** -> .*, * -> .*, ? -> .) safely by escaping literals first
    escaped =
      pattern
      |> String.split("**")
      |> Enum.map(fn segment ->
        segment
        |> String.split("*")
        |> Enum.map(fn piece ->
          piece
          |> String.split("?")
          |> Enum.map(&Regex.escape/1)
          |> Enum.join(".")
        end)
        |> Enum.join(".*")
      end)
      |> Enum.join(".*")

    Regex.compile!("\\A" <> escaped <> "\\z", "i")
  end

  defp normalize_reachability(val) when val in ["no", :no], do: "no"
  defp normalize_reachability(val) when val in ["yes", :yes], do: "yes"
  defp normalize_reachability(val) when val in ["unknown", :unknown, nil, ""], do: "unknown"
  defp normalize_reachability(other), do: to_string(other)

  defp normalize_prefix(nil), do: @default_prefix

  defp normalize_prefix(prefix) when is_binary(prefix) do
    trimmed = prefix |> String.trim() |> strip_heads_prefix()

    if trimmed == "" or String.contains?(trimmed, "..") or
         Regex.match?(@invalid_branch_chars_regex, trimmed) do
      nil
    else
      trimmed
    end
  end

  defp normalize_prefix(_), do: nil

  defp strip_heads_prefix(ref) when is_binary(ref) do
    ref |> String.trim() |> String.replace_prefix("refs/heads/", "")
  end

  defp strip_heads_prefix(_), do: ""

  defp valid_branch_name?(name) when is_binary(name) do
    name != "" and
      not String.starts_with?(name, "/") and
      not String.ends_with?(name, "/") and
      not String.ends_with?(name, ".lock") and
      not String.contains?(name, "..") and
      not String.contains?(name, "//") and
      not Regex.match?(@invalid_branch_chars_regex, name)
  end

  defp has_safe_prefix?(branch, prefix) do
    String.starts_with?(branch, prefix) and byte_size(branch) > byte_size(prefix)
  end

  defp compute_run_slug(params, target_branch, prefix) do
    cond do
      is_binary(Map.get(params, "run_slug")) and Map.get(params, "run_slug") != "" ->
        Map.get(params, "run_slug")

      is_binary(Map.get(params, "run_id")) and Map.get(params, "run_id") != "" ->
        Map.get(params, "run_id")

      is_binary(prefix) and String.starts_with?(target_branch, prefix) ->
        String.replace_prefix(target_branch, prefix, "")

      target_branch != "" ->
        target_branch

      true ->
        "candidate"
    end
  end

  defp to_string_map(%_{} = struct), do: struct |> Map.from_struct() |> to_string_map()

  defp to_string_map(map) when is_map(map) do
    Map.new(map, fn
      {k, v} when is_atom(k) -> {Atom.to_string(k), v}
      {k, v} -> {to_string(k), v}
    end)
  end

  defp to_string_map(kw) when is_list(kw) do
    kw |> Enum.into(%{}) |> to_string_map()
  end

  defp truthy?(val), do: val in [true, 1, "1", "true"]
end
