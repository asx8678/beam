defmodule BeamWeb.NewRunLive.Input do
  @moduledoc false

  alias BeamWeb.RunComponents
  @default_credit_limit_micros 10_000_000
  @default_stop_threshold_bps 9_000
  @pr_url_regex ~r{https?://[^\s"'<>]+(?:/pull/\d+|/pullrequest/\d+|/merge_requests/\d+)[^\s"'<>]*}i
  @pr_link_pattern ~r{(?:/pull/\d+|/pullrequest/\d+|/merge_requests/\d+)}i
  use BeamWeb, :html

  def extract_pr_url(text) when is_binary(text) do
    case Regex.run(@pr_url_regex, text) do
      [url | _] -> String.trim_trailing(url, ".,);]!")
      _ -> nil
    end
  end

  def extract_pr_url(_), do: nil

  def looks_like_pr_link?(goal, pr_url) do
    text = "#{goal} #{pr_url}"
    Regex.match?(@pr_link_pattern, text)
  end

  def clean_backticks(str) when is_binary(str), do: String.replace(str, "`", "")

  def clean_backticks(other), do: other

  def format_suggestion_reason(:repo_url_match), do: "repo URL match"

  def format_suggestion_reason(:companion_repo_match), do: "companion repo match"

  def format_suggestion_reason(:name_match), do: "project name match"

  def format_suggestion_reason(:repo_slug_match), do: "repo slug match"

  def format_suggestion_reason(:companion_slug_match), do: "companion slug match"

  def format_suggestion_reason(other), do: RunComponents.format_blocker_atom(other)

  def format_launch_error(:project_not_found), do: "Selected project no longer exists."

  def format_launch_error(:missing_goal), do: "Goal cannot be empty."

  def format_launch_error(:missing_pr_ref),
    do: "PR Head Ref / Branch is required for Read-only PR Review runs."

  def format_launch_error({:ref_not_found, ref}),
    do: "Git ref #{ref} was not found in the repository."

  def format_launch_error(other), do: RunComponents.format_reason(other)

  def blank_to_nil(nil), do: nil

  def blank_to_nil(str) when is_binary(str) do
    trimmed = String.trim(str)
    if trimmed == "", do: nil, else: trimmed
  end

  def blank_to_nil(_), do: nil

  def default_credit_limit_micros, do: @default_credit_limit_micros

  def default_stop_threshold_bps, do: @default_stop_threshold_bps

  def parse_credits_to_micros(val, default) when is_binary(val) do
    case parse_scaled_decimal(val, 6) do
      {:ok, micros} when micros >= 0 -> micros
      _ -> default
    end
  end

  def parse_credits_to_micros(n, _default) when is_integer(n) and n >= 0, do: n * 1_000_000

  def parse_credits_to_micros(n, default) when is_float(n) and n >= 0 do
    parse_credits_to_micros(:erlang.float_to_binary(n, decimals: 6), default)
  end

  def parse_credits_to_micros(_, default), do: default

  def parse_pct_to_bps(val, default) when is_binary(val) do
    case parse_scaled_decimal(val, 2) do
      {:ok, bps} -> bps |> max(1_000) |> min(10_000)
      _ -> default
    end
  end

  def parse_pct_to_bps(n, _default) when is_integer(n),
    do: (n * 100) |> max(1_000) |> min(10_000)

  def parse_pct_to_bps(n, default) when is_float(n) do
    parse_pct_to_bps(:erlang.float_to_binary(n, decimals: 2), default)
  end

  def parse_pct_to_bps(_, default), do: default

  defp parse_scaled_decimal(str, scale) when is_binary(str) and is_integer(scale) and scale > 0 do
    trimmed = String.trim(str)

    if trimmed == "" or String.starts_with?(trimmed, "-") do
      :error
    else
      factor = Integer.pow(10, scale)

      case String.split(trimmed, ".") do
        [whole_s] ->
          with {whole, ""} <- Integer.parse(whole_s),
               true <- whole >= 0 do
            {:ok, whole * factor}
          else
            _ -> :error
          end

        [whole_s, frac_s] ->
          if whole_s == "" and frac_s == "" do
            :error
          else
            whole_part = if whole_s == "", do: "0", else: whole_s
            frac_norm = frac_s |> String.slice(0, scale) |> String.pad_trailing(scale, "0")

            if digits_only?(whole_part) and digits_only?(frac_s) do
              {whole, ""} = Integer.parse(whole_part)
              {frac, ""} = Integer.parse(frac_norm)
              {:ok, whole * factor + frac}
            else
              :error
            end
          end

        _ ->
          :error
      end
    end
  end

  defp digits_only?(""), do: true

  defp digits_only?(str), do: Regex.match?(~r/\A\d+\z/, str)

  def format_micros_as_credits(micros) when is_integer(micros) and micros >= 0 do
    whole = div(micros, 1_000_000)
    frac = rem(micros, 1_000_000)

    if frac == 0 do
      "#{whole}.0"
    else
      trimmed_frac =
        frac
        |> Integer.to_string()
        |> String.pad_leading(6, "0")
        |> String.trim_trailing("0")

      "#{whole}.#{trimmed_frac}"
    end
  end

  def format_micros_as_credits(_), do: "10.0"

  def format_bps_as_pct(bps) when is_integer(bps) do
    whole = div(bps, 100)
    frac = rem(bps, 100)

    if frac == 0 do
      Integer.to_string(whole)
    else
      trimmed_frac =
        frac
        |> Integer.to_string()
        |> String.pad_leading(2, "0")
        |> String.trim_trailing("0")

      "#{whole}.#{trimmed_frac}"
    end
  end

  def format_bps_as_pct(_), do: "90"

  def parse_pos_int(str, default) when is_binary(str) do
    case Integer.parse(String.trim(str)) do
      {n, ""} when n > 0 -> n
      _ -> default
    end
  end

  def parse_pos_int(n, _default) when is_integer(n) and n > 0, do: n

  def parse_pos_int(_, default), do: default

  def parse_non_neg_int(str, default) when is_binary(str) do
    case Integer.parse(String.trim(str)) do
      {n, ""} when n >= 0 -> n
      _ -> default
    end
  end

  def parse_non_neg_int(n, _default) when is_integer(n) and n >= 0, do: n

  def parse_non_neg_int(_, default), do: default

  def parse_int_clamped(val, default, lo, hi) do
    parsed = parse_non_neg_int(val, default)
    parsed |> max(lo) |> min(hi)
  end
end
