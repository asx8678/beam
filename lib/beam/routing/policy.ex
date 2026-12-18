defmodule Beam.Routing.Policy do
  @moduledoc """
  Pure functional planner routing, Opus turn allowance mapping, and pre-dispatch
  effort-mismatch fallback policy (`IMPLEMENTATION_PLAN.md` §4.2).

  Hard invariants enforced structurally:
  - Routine runs have `opus_turn_allowance = 0` and can never select Opus.
  - Moderately complex planning, discovery fan-out, and conflict reconciliation
    attempt `haiku_max` (`haiku_5_5` + effort `"max"`) first — spending 0 Opus
    turns whenever the plan validates cleanly.
  - Critical runs (`opus_turn_allowance = 2`) strictly preserve 1 Opus turn for
    final review of the exact candidate commit SHA.
  - Effort-mismatch fallback (`block_and_ask` default, or
    `downgrade_to_haiku_standard` for `haiku_max` only) can **never** silently
    escalate to or spend an Opus turn.
  """

  alias Beam.ACP.Client.{ConfigTarget, Mismatch}

  @risk_ranks %{
    "routine" => 0,
    "complex" => 1,
    "critical" => 2
  }

  @base_allowances %{
    "routine" => 0,
    "complex" => 1,
    "critical" => 2
  }

  @type risk_category :: String.t() | :routine | :complex | :critical
  @type planner_tier :: String.t() | :haiku_5_5 | :haiku_max | :opus_5_5

  @doc """
  Normalizes a risk category atom or string to `"routine" | "complex" | "critical"`.
  """
  @spec normalize_risk(term()) :: String.t()
  def normalize_risk(cat) when cat in [:routine, "routine"], do: "routine"
  def normalize_risk(cat) when cat in [:complex, "complex"], do: "complex"
  def normalize_risk(cat) when cat in [:critical, "critical"], do: "critical"
  def normalize_risk(_), do: "routine"

  @doc """
  Returns the monotonic rank (`0..2`) of a risk category.
  """
  @spec risk_rank(risk_category()) :: 0 | 1 | 2
  def risk_rank(cat), do: Map.fetch!(@risk_ranks, normalize_risk(cat))

  @doc """
  Returns the higher (more conservative) of two risk categories.
  """
  @spec max_risk(risk_category(), risk_category()) :: String.t()
  def max_risk(a, b) do
    na = normalize_risk(a)
    nb = normalize_risk(b)
    if risk_rank(na) >= risk_rank(nb), do: na, else: nb
  end

  @doc """
  Maps a risk category to its root-run Opus turn allowance:
  - `"routine"` -> `0`
  - `"complex"` -> `1`
  - `"critical"` -> `2`
  """
  @spec base_opus_allowance(risk_category()) :: 0 | 1 | 2
  def base_opus_allowance(cat), do: Map.fetch!(@base_allowances, normalize_risk(cat))

  @doc """
  Returns `true` iff the risk category requires a mandatory final review
  (Opus or explicit human sign-off) bound to the exact candidate commit SHA.
  """
  @spec opus_final_review_required?(risk_category()) :: boolean()
  def opus_final_review_required?(cat), do: normalize_risk(cat) == "critical"

  @doc """
  Returns the canonical model, reasoning effort, and ACP `%ConfigTarget{}` for
  the given planner tier (`"haiku_5_5"`, `"haiku_max"`, or `"opus_5_5"`).
  """
  @spec planner_config(planner_tier()) :: %{
          planner: String.t(),
          model: String.t(),
          effort: String.t(),
          acp_target: ConfigTarget.t(),
          consumes_opus_turn: boolean()
        }
  def planner_config(tier) when tier in [:haiku_5_5, "haiku_5_5"] do
    %{
      planner: "haiku_5_5",
      model: "haiku_5_5",
      effort: "default",
      acp_target: %ConfigTarget{model: "haiku_5_5", effort: "default"},
      consumes_opus_turn: false
    }
  end

  def planner_config(tier) when tier in [:haiku_max, "haiku_max"] do
    %{
      planner: "haiku_max",
      model: "haiku_5_5",
      effort: "max",
      acp_target: %ConfigTarget{model: "haiku_5_5", effort: "max"},
      consumes_opus_turn: false
    }
  end

  def planner_config(tier) when tier in [:opus_5_5, "opus_5_5"] do
    %{
      planner: "opus_5_5",
      model: "opus_5_5",
      effort: "low",
      acp_target: %ConfigTarget{model: "opus_5_5", effort: "low"},
      consumes_opus_turn: true
    }
  end

  @doc """
  Returns `true` when the run is permitted to spend a non-final-review Opus turn
  (`"strategy"` or `"escalation"`), enforcing the Critical final-review
  reservation invariant.
  """
  @spec can_spend_non_final_opus?(risk_category(), integer(), boolean()) :: boolean()
  def can_spend_non_final_opus?(
        risk_category,
        remaining_opus_turns,
        final_review_satisfied? \\ false
      )
      when is_integer(remaining_opus_turns) do
    case normalize_risk(risk_category) do
      "routine" ->
        false

      "complex" ->
        remaining_opus_turns >= 1

      "critical" ->
        if(final_review_satisfied?,
          do: remaining_opus_turns >= 1,
          else: remaining_opus_turns >= 2
        )
    end
  end

  @doc """
  Deterministically selects the planner tier for a planning or review decision.

  Context keys:
  - `:phase` - `:initial_assessment | :routine_execution | :planning | :discovery_expansion | :amendment | :reconcile_conflict | :strategic_escalation | :final_review`
  - `:risk_category` - `"routine" | "complex" | "critical"` (default `"routine"`)
  - `:remaining_opus_turns` - non-negative integer (default derived from risk)
  - `:opus_final_review_satisfied` - boolean (default `false`)
  - `:haiku_max_failed_attempts` - integer count of failed Haiku Max attempts (default `0`; Opus escalation allowed only after validation failure + 1 focused correction, i.e. `>= 2`)
  - `:hard_strategic_choice` - boolean (default `false`)
  - `:unresolved_critical_dependencies` - boolean (default `false`)
  - `:conflicting_evidence` - boolean (default `false`)
  - `:moderate_complexity` - boolean (default `false`)
  """
  @spec select_planner(map()) ::
          {:ok, map()} | {:blocked, map()}
  def select_planner(context) when is_map(context) do
    phase = Map.get(context, :phase, :planning)
    risk = normalize_risk(Map.get(context, :risk_category, "routine"))

    remaining =
      case Map.get(context, :remaining_opus_turns) do
        n when is_integer(n) -> n
        _ -> base_opus_allowance(risk)
      end

    final_satisfied? = Map.get(context, :opus_final_review_satisfied, false) == true
    haiku_max_failures = Map.get(context, :haiku_max_failed_attempts, 0)
    hard_choice? = Map.get(context, :hard_strategic_choice, false) == true
    unresolved_deps? = Map.get(context, :unresolved_critical_dependencies, false) == true
    conflicting? = Map.get(context, :conflicting_evidence, false) == true
    moderate? = Map.get(context, :moderate_complexity, false) == true

    case phase do
      p when p in [:initial_assessment, :routine_execution] ->
        {:ok,
         planner_config("haiku_5_5")
         |> Map.merge(%{purpose: nil, reason: "Standard Haiku 5.5 handles #{p}"})}

      :final_review ->
        select_final_review_planner(
          risk,
          remaining,
          hard_choice? or unresolved_deps? or conflicting?
        )

      :strategic_escalation ->
        select_opus_strategy_or_block(
          risk,
          remaining,
          final_satisfied?,
          "strategy",
          "Explicit strategic escalation requested"
        )

      p when p in [:planning, :discovery_expansion, :amendment, :reconcile_conflict] ->
        opus_trigger? =
          haiku_max_failures >= 2 or hard_choice? or unresolved_deps?

        needs_haiku_max? =
          p in [:discovery_expansion, :reconcile_conflict] or
            risk in ["complex", "critical"] or
            moderate? or
            conflicting?

        cond do
          opus_trigger? and can_spend_non_final_opus?(risk, remaining, final_satisfied?) ->
            purpose = if haiku_max_failures >= 2, do: "escalation", else: "strategy"

            reason =
              cond do
                haiku_max_failures >= 2 ->
                  "Escalating to Opus 5.5 (low effort) after Haiku Max failed validation + focused correction"

                unresolved_deps? ->
                  "Escalating to Opus 5.5 (low effort) due to unresolved critical dependencies after investigation"

                true ->
                  "Escalating to Opus 5.5 (low effort) for hard strategic trade-off"
              end

            {:ok, planner_config("opus_5_5") |> Map.merge(%{purpose: purpose, reason: reason})}

          haiku_max_failures >= 2 ->
            block_reason = non_final_opus_block_reason(risk, remaining, final_satisfied?)

            {:blocked,
             %{
               reason: block_reason,
               planner: nil,
               consumes_opus_turn: false,
               remediation: remediation_for_budget_block(block_reason)
             }}

          needs_haiku_max? ->
            {:ok,
             planner_config("haiku_max")
             |> Map.merge(%{
               purpose: nil,
               reason: "Attempting Haiku Max first for #{p} (0 Opus turns spent)"
             })}

          true ->
            {:ok,
             planner_config("haiku_5_5")
             |> Map.merge(%{
               purpose: nil,
               reason: "Routine #{p} handled by Haiku 5.5 (0 Opus turns spent)"
             })}
        end

      _ ->
        {:ok,
         planner_config("haiku_5_5")
         |> Map.merge(%{purpose: nil, reason: "Defaulting to Haiku 5.5"})}
    end
  end

  @doc """
  Evaluates pre-dispatch ACP effort/model capability mismatch according to
  `fallback_policy` (`"block_and_ask"` default, or `"downgrade_to_haiku_standard"`).

  Hard invariants:
  - **NEVER** silently escalates to or spends an Opus turn (`consumes_opus_turn: false`).
  - `"downgrade_to_haiku_standard"` is permitted **ONLY** for `"haiku_max"`.
  - Any mismatch on `"opus_5_5"` ALWAYS blocks and asks (`:block_and_ask`).
  """
  @spec handle_effort_mismatch(planner_tier(), Mismatch.t() | map(), String.t() | nil) ::
          {:block_and_ask, map()} | {:downgrade, map()}
  def handle_effort_mismatch(requested_planner, mismatch, fallback_policy \\ "block_and_ask") do
    planner_str = normalize_planner_name(requested_planner)
    policy_str = normalize_fallback_policy(fallback_policy)
    mismatch_payload = serialize_mismatch(planner_str, mismatch)

    cond do
      planner_str == "haiku_max" and policy_str == "downgrade_to_haiku_standard" ->
        cfg = planner_config("haiku_5_5")

        {:downgrade,
         %{
           action: :downgrade_to_haiku_standard,
           requested_planner: planner_str,
           fallback_planner: cfg.planner,
           fallback_model: cfg.model,
           fallback_effort: cfg.effort,
           acp_target: cfg.acp_target,
           consumes_opus_turn: false,
           badge: "Downgraded: Haiku 5.5 (standard effort)",
           mismatch_payload: mismatch_payload,
           message:
             "Haiku Max reasoning effort unavailable; downgraded to standard Haiku 5.5 per run fallback policy (0 Opus turns spent)."
         }}

      planner_str == "opus_5_5" ->
        {:block_and_ask,
         %{
           action: :block_and_ask,
           requested_planner: planner_str,
           fallback_planner: nil,
           fallback_model: nil,
           fallback_effort: nil,
           acp_target: nil,
           consumes_opus_turn: false,
           badge: nil,
           mismatch_payload: mismatch_payload,
           choices: ["fix_acp_effort_config", "record_human_review", "cancel_run"],
           message:
             "Opus 5.5 (effort: low) could not be verified before prompt dispatch; turn released unspent. Explicit operator action is required."
         }}

      true ->
        {:block_and_ask,
         %{
           action: :block_and_ask,
           requested_planner: planner_str,
           fallback_planner: nil,
           fallback_model: nil,
           fallback_effort: nil,
           acp_target: nil,
           consumes_opus_turn: false,
           badge: nil,
           mismatch_payload: mismatch_payload,
           choices: ["downgrade_to_haiku_standard", "fix_acp_effort_config", "cancel_run"],
           message:
             "Requested reasoning effort for #{planner_str} is unavailable in the active ACP session. Paused without spending Opus."
         }}
    end
  end

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp select_final_review_planner("critical", remaining, _needs_opus?) when remaining >= 1 do
    {:ok,
     planner_config("opus_5_5")
     |> Map.merge(%{
       purpose: "final_review",
       reason: "Mandatory Critical final review bound to exact candidate commit SHA"
     })}
  end

  defp select_final_review_planner("critical", _remaining, _needs_opus?) do
    {:blocked,
     %{
       reason: :human_critical_review_required,
       planner: nil,
       consumes_opus_turn: false,
       remediation:
         "Critical run has 0 Opus turns remaining for final review. Record explicit human review for this candidate commit or approve +1 Opus turn."
     }}
  end

  defp select_final_review_planner("complex", remaining, true) when remaining >= 1 do
    {:ok,
     planner_config("opus_5_5")
     |> Map.merge(%{
       purpose: "final_review",
       reason: "Complex run final judgment for unresolved trade-off"
     })}
  end

  defp select_final_review_planner(_risk, _remaining, _needs_opus?) do
    {:ok,
     planner_config("haiku_5_5")
     |> Map.merge(%{
       purpose: nil,
       worker_profile: "haiku_reviewer",
       reason: "Fresh independent Haiku reviewer handles review (0 Opus turns spent)"
     })}
  end

  defp select_opus_strategy_or_block(risk, remaining, final_satisfied?, purpose, reason) do
    if can_spend_non_final_opus?(risk, remaining, final_satisfied?) do
      {:ok, planner_config("opus_5_5") |> Map.merge(%{purpose: purpose, reason: reason})}
    else
      block_reason = non_final_opus_block_reason(risk, remaining, final_satisfied?)

      {:blocked,
       %{
         reason: block_reason,
         planner: nil,
         consumes_opus_turn: false,
         remediation: remediation_for_budget_block(block_reason)
       }}
    end
  end

  defp non_final_opus_block_reason("routine", _remaining, _final_satisfied?),
    do: :routine_forbids_opus

  defp non_final_opus_block_reason("critical", remaining, false) when remaining == 1,
    do: :reserved_for_final_review

  defp non_final_opus_block_reason(_risk, remaining, _final_satisfied?) when remaining <= 0,
    do: :opus_allowance_exhausted

  defp non_final_opus_block_reason(_risk, _remaining, _final_satisfied?),
    do: :opus_allowance_exhausted

  defp remediation_for_budget_block(:routine_forbids_opus) do
    "Routine runs allow 0 Opus turns. Reclassify risk or resolve with Haiku/fresh Haiku reviewer."
  end

  defp remediation_for_budget_block(:reserved_for_final_review) do
    "The remaining Opus turn on this Critical run is strictly reserved for final review of the candidate commit."
  end

  defp remediation_for_budget_block(:opus_allowance_exhausted) do
    "Root-run Opus turn allowance is exhausted. Request an explicit operator budget increase or resolve via human decision."
  end

  defp normalize_planner_name(p) when p in [:haiku_5_5, "haiku_5_5"], do: "haiku_5_5"
  defp normalize_planner_name(p) when p in [:haiku_max, "haiku_max"], do: "haiku_max"
  defp normalize_planner_name(p) when p in [:opus_5_5, "opus_5_5"], do: "opus_5_5"
  defp normalize_planner_name(other), do: to_string(other)

  defp normalize_fallback_policy("downgrade_to_haiku_standard"), do: "downgrade_to_haiku_standard"
  defp normalize_fallback_policy(:downgrade_to_haiku_standard), do: "downgrade_to_haiku_standard"
  defp normalize_fallback_policy(_), do: "block_and_ask"

  defp serialize_mismatch(planner_str, %Mismatch{} = m) do
    %{
      "requested_planner" => planner_str,
      "reason" => to_string(m.reason || "effort_mismatch"),
      "requested_model" => m.requested_model,
      "active_model" => m.active_model,
      "requested_effort" => m.requested_effort,
      "active_effort" => m.active_effort,
      "available_models" => m.available_models || [],
      "available_efforts" => m.available_efforts || [],
      "protocol_version" => to_string(m.protocol_version || :unknown),
      "message" => m.message || "ACP model/effort capability mismatch"
    }
  end

  defp serialize_mismatch(planner_str, map) when is_map(map) do
    %{
      "requested_planner" => planner_str,
      "reason" => to_string(Map.get(map, :reason) || Map.get(map, "reason") || "effort_mismatch"),
      "requested_model" => Map.get(map, :requested_model) || Map.get(map, "requested_model"),
      "active_model" => Map.get(map, :active_model) || Map.get(map, "active_model"),
      "requested_effort" => Map.get(map, :requested_effort) || Map.get(map, "requested_effort"),
      "active_effort" => Map.get(map, :active_effort) || Map.get(map, "active_effort"),
      "available_models" =>
        Map.get(map, :available_models) || Map.get(map, "available_models") || [],
      "available_efforts" =>
        Map.get(map, :available_efforts) || Map.get(map, "available_efforts") || [],
      "protocol_version" =>
        to_string(Map.get(map, :protocol_version) || Map.get(map, "protocol_version") || :unknown),
      "message" =>
        Map.get(map, :message) || Map.get(map, "message") ||
          "ACP model/effort capability mismatch"
    }
  end

  defp serialize_mismatch(planner_str, other) do
    %{
      "requested_planner" => planner_str,
      "reason" => inspect(other),
      "message" => "ACP capability mismatch: #{inspect(other)}"
    }
  end
end
