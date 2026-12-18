defmodule Beam.Routing.RiskEngine do
  @moduledoc """
  Deterministic Elixir risk classifier applying `project.risk_rules_json` plus
  built-in safety baselines independently of model self-assessment
  (`IMPLEMENTATION_PLAN.md` §4.2).

  Key guarantees:
  - Model self-assessment (`proposed_risk: "routine"`) can **never** downgrade a
    deterministic Elixir risk classification regardless of diff size.
  - Shared resources, production routing (ALB/DNS/ingress), permissions/auth,
    and data-integrity/migration surfaces automatically elevate risk to
    `"complex"` or `"critical"`.
  - Mid-run reassessment (`reassess/3`) is strictly monotonic
    (`routine -> complex -> critical`).
  """

  alias Beam.Routing.Policy
  alias Beam.Schemas.Project

  @default_critical_path_patterns [
    "priv/repo/migrations/*",
    "migrations/*",
    "db/migrate/*",
    "terraform/*alb*",
    "terraform/*dns*",
    "terraform/*route*",
    "infra/*alb*",
    "infra/*ingress*",
    "infra/*iam*",
    "k8s/*ingress*",
    "lib/*/auth*",
    "lib/*/permissions*",
    "lib/*/rbac*"
  ]

  @default_critical_keywords [
    "production routing",
    "alb listener",
    "alb target",
    "load balancer",
    "dns record",
    "route53",
    "iam policy",
    "permission boundary",
    "rbac",
    "authentication",
    "authorization",
    "data integrity",
    "schema migration",
    "backfill",
    "billing ledger",
    "payment settlement"
  ]

  @default_complex_keywords [
    "shared library",
    "shared resource",
    "shared module",
    "multi-service",
    "cross-service",
    "public contract",
    "breaking change",
    "concurrency",
    "deadlock",
    "cache invalidation"
  ]

  @doc """
  Classifies risk deterministically from `project_or_rules` (a `%Project{}`,
  JSON string, or decoded map) and `context` (changed/touched paths, affected
  systems, goal/findings text, optional model `proposed_risk`).

  Returns:
  ```elixir
  %{
    risk_category: "routine" | "complex" | "critical",
    reasons: [String.t()],
    reason_summary: String.t(),
    matched_rules: [map()],
    opus_turn_allowance: 0 | 1 | 2,
    opus_final_review_required: boolean(),
    determined_by: :elixir_rules | :model_elevation | :default_routine
  }
  ```
  """
  @spec classify(Project.t() | map() | String.t() | nil, map()) :: map()
  def classify(project_or_rules, context \\ %{}) when is_map(context) do
    rules = extract_rules(project_or_rules)
    paths = extract_paths(context)
    systems = extract_systems(context)
    texts = extract_texts(context)
    combined_text = texts |> Enum.join("\n") |> String.downcase()

    matches =
      []
      |> match_path_rules(
        "critical",
        :critical_paths,
        Map.get(rules, "critical_paths", []),
        paths
      )
      |> match_path_rules(
        "critical",
        :production_routing,
        Map.get(rules, "production_routing", []),
        paths
      )
      |> match_path_rules(
        "critical",
        :permissions_paths,
        Map.get(rules, "permissions_paths", []),
        paths
      )
      |> match_path_rules(
        "critical",
        :data_integrity_paths,
        Map.get(rules, "data_integrity_paths", []),
        paths
      )
      |> match_path_rules("complex", :complex_paths, Map.get(rules, "complex_paths", []), paths)
      |> match_path_rules(
        "complex",
        :shared_resources,
        Map.get(rules, "shared_resources", []),
        paths
      )
      |> match_keyword_rules(
        "critical",
        :critical_keywords,
        Map.get(rules, "critical_keywords", []),
        combined_text
      )
      |> match_keyword_rules(
        "critical",
        :production_routing_keyword,
        Map.get(rules, "production_routing", []),
        combined_text
      )
      |> match_keyword_rules(
        "complex",
        :complex_keywords,
        Map.get(rules, "complex_keywords", []),
        combined_text
      )
      |> match_keyword_rules(
        "complex",
        :shared_resources_keyword,
        Map.get(rules, "shared_resources", []),
        combined_text
      )
      |> match_builtin_rules(rules, paths, systems, combined_text)
      |> Enum.uniq()

    elixir_risk =
      Enum.reduce(matches, "routine", fn match, acc ->
        Policy.max_risk(acc, match.level)
      end)

    allow_model_elevation? = Map.get(context, :allow_model_elevation, true) != false

    proposed_risk =
      case Map.get(context, :proposed_risk) || Map.get(context, "proposed_risk") do
        nil -> nil
        val -> Policy.normalize_risk(val)
      end

    # Model self-assessment can NEVER downgrade Elixir's deterministic classification.
    {final_risk, determined_by, extra_reasons} =
      cond do
        allow_model_elevation? and not is_nil(proposed_risk) and
            Policy.risk_rank(proposed_risk) > Policy.risk_rank(elixir_risk) ->
          {proposed_risk, :model_elevation,
           ["Model assessment elevated risk to #{proposed_risk}"]}

        matches != [] ->
          {elixir_risk, :elixir_rules, []}

        true ->
          {"routine", :default_routine, []}
      end

    reasons =
      (Enum.map(matches, & &1.reason) ++ extra_reasons)
      |> Enum.uniq()

    reason_summary =
      case reasons do
        [] -> "No complex or critical risk rules matched"
        list -> Enum.join(list, "; ")
      end

    %{
      risk_category: final_risk,
      reasons: reasons,
      reason_summary: reason_summary,
      matched_rules: matches,
      opus_turn_allowance: Policy.base_opus_allowance(final_risk),
      opus_final_review_required: Policy.opus_final_review_required?(final_risk),
      determined_by: determined_by
    }
  end

  @doc """
  Monotonically reassesses a run's risk tier as new investigation findings,
  touched files, or affected systems arrive mid-run.

  Never downgrades `current_risk_category`.
  """
  @spec reassess(Policy.risk_category(), Project.t() | map() | String.t() | nil, map()) :: map()
  def reassess(current_risk_category, project_or_rules, new_context \\ %{})
      when is_map(new_context) do
    current = Policy.normalize_risk(current_risk_category)
    assessment = classify(project_or_rules, new_context)
    effective = Policy.max_risk(current, assessment.risk_category)
    elevated? = Policy.risk_rank(effective) > Policy.risk_rank(current)

    assessment
    |> Map.put(:previous_risk, current)
    |> Map.put(:risk_category, effective)
    |> Map.put(:elevated?, elevated?)
    |> Map.put(:opus_turn_allowance, Policy.base_opus_allowance(effective))
    |> Map.put(:opus_final_review_required, Policy.opus_final_review_required?(effective))
  end

  # ---------------------------------------------------------------------------
  # Rule Extraction & Matching
  # ---------------------------------------------------------------------------

  defp extract_rules(%Project{risk_rules_json: json}), do: extract_rules(json)

  defp extract_rules(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> stringify_keys(map)
      _ -> %{}
    end
  end

  defp extract_rules(map) when is_map(map) do
    case Map.get(map, :risk_rules_json) || Map.get(map, "risk_rules_json") do
      json when is_binary(json) -> extract_rules(json)
      _ -> stringify_keys(map)
    end
  end

  defp extract_rules(_), do: %{}

  defp extract_paths(context) do
    keys = [
      :paths,
      "paths",
      :changed_paths,
      "changed_paths",
      :files,
      "files",
      :write_paths,
      "write_paths"
    ]

    keys
    |> Enum.flat_map(fn k ->
      case Map.get(context, k) do
        list when is_list(list) -> Enum.map(list, &normalize_path/1)
        _ -> []
      end
    end)
    |> Enum.reject(&(&1 == ""))
    |> Enum.uniq()
  end

  defp extract_systems(context) do
    keys = [:affected_systems, "affected_systems", :services, "services", :consumers, "consumers"]

    keys
    |> Enum.flat_map(fn k ->
      case Map.get(context, k) do
        list when is_list(list) -> Enum.map(list, &(&1 |> to_string() |> String.trim()))
        _ -> []
      end
    end)
    |> Enum.reject(&(&1 == ""))
    |> Enum.uniq()
  end

  defp extract_texts(context) do
    scalar_keys = [:goal, "goal", :scope, "scope", :summary, "summary", :risk_notes, "risk_notes"]

    list_keys = [
      :findings,
      "findings",
      :evidence_summaries,
      "evidence_summaries",
      :missing_facts,
      "missing_facts",
      :affected_systems,
      "affected_systems"
    ]

    scalars =
      scalar_keys
      |> Enum.map(&Map.get(context, &1))
      |> Enum.filter(&is_binary/1)

    lists =
      list_keys
      |> Enum.flat_map(fn k ->
        case Map.get(context, k) do
          list when is_list(list) -> Enum.map(list, &to_string/1)
          _ -> []
        end
      end)

    scalars ++ lists
  end

  defp match_path_rules(acc, level, rule_kind, patterns, paths)
       when is_list(patterns) and patterns != [] and paths != [] do
    new_matches =
      for pattern <- patterns,
          is_binary(pattern),
          trimmed = String.trim(pattern),
          trimmed != "",
          path <- paths,
          path_matches_pattern?(path, trimmed) do
        %{
          level: level,
          rule: rule_kind,
          pattern: trimmed,
          matched: path,
          reason: "Path `#{path}` matched #{rule_kind} rule `#{trimmed}` (#{level})"
        }
      end

    acc ++ new_matches
  end

  defp match_path_rules(acc, _level, _rule_kind, _patterns, _paths), do: acc

  defp match_keyword_rules(acc, level, rule_kind, keywords, combined_text)
       when is_list(keywords) and keywords != [] and combined_text != "" do
    new_matches =
      for kw <- keywords,
          is_binary(kw),
          trimmed = String.trim(kw),
          trimmed != "",
          keyword_matches?(combined_text, String.downcase(trimmed)) do
        %{
          level: level,
          rule: rule_kind,
          pattern: trimmed,
          matched: trimmed,
          reason: "Text matched #{rule_kind} keyword `#{trimmed}` (#{level})"
        }
      end

    acc ++ new_matches
  end

  defp match_keyword_rules(acc, _level, _rule_kind, _keywords, _combined_text), do: acc

  defp match_builtin_rules(acc, rules, paths, systems, combined_text) do
    use_builtins? = Map.get(rules, "disable_default_rules") != true

    if use_builtins? do
      acc =
        acc
        |> match_path_rules(
          "critical",
          :default_critical_path,
          @default_critical_path_patterns,
          paths
        )
        |> match_keyword_rules(
          "critical",
          :default_critical_keyword,
          @default_critical_keywords,
          combined_text
        )
        |> match_keyword_rules(
          "complex",
          :default_complex_keyword,
          @default_complex_keywords,
          combined_text
        )

      if length(systems) >= 3 do
        acc ++
          [
            %{
              level: "complex",
              rule: :multi_system_blast_radius,
              pattern: "affected_systems>=3",
              matched: Enum.join(systems, ", "),
              reason:
                "Impacts #{length(systems)} systems/consumers (#{Enum.join(Enum.take(systems, 5), ", ")}) (complex)"
            }
          ]
      else
        acc
      end
    else
      acc
    end
  end

  defp path_matches_pattern?(path, pattern) do
    norm_path = normalize_path(path)
    norm_pat = normalize_path(pattern)

    cond do
      norm_pat == "" ->
        false

      norm_path == norm_pat ->
        true

      String.ends_with?(norm_pat, "/") ->
        String.starts_with?(norm_path, norm_pat)

      String.contains?(norm_pat, "*") ->
        regex_str =
          norm_pat
          |> Regex.escape()
          |> String.replace("\\*\\*", ".*")
          |> String.replace("\\*", "[^/]*")

        Regex.match?(~r/\A#{regex_str}\z/i, norm_path) or
          Regex.match?(~r/\A#{regex_str}\//i, norm_path)

      true ->
        String.starts_with?(norm_path, norm_pat <> "/") or
          String.contains?(String.downcase(norm_path), String.downcase(norm_pat))
    end
  end

  defp keyword_matches?(haystack, needle) do
    if String.contains?(needle, ["/", "*", "."]) do
      String.contains?(haystack, needle)
    else
      escaped = Regex.escape(needle)
      Regex.match?(~r/(?:^|[^a-z0-9_])#{escaped}(?:$|[^a-z0-9_])/, haystack)
    end
  end

  defp normalize_path(path) do
    path
    |> to_string()
    |> String.trim()
    |> String.replace("\\", "/")
    |> String.trim_leading("./")
    |> String.trim_leading("/")
  end

  defp stringify_keys(map) do
    Map.new(map, fn {k, v} -> {to_string(k), v} end)
  end
end
