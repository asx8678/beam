defmodule BeamWeb.ReviewLive.Presentation do
  @moduledoc false

  import BeamWeb.RunComponents, only: [format_reason: 1]
  use BeamWeb, :html

  def risk_tone("critical"), do: :danger

  def risk_tone("complex"), do: :warn

  def risk_tone(_), do: :neutral

  def severity_tone("critical"), do: :danger

  def severity_tone("high"), do: :danger

  def severity_tone("medium"), do: :warn

  def severity_tone(_), do: :neutral

  def compliance_tone(:compliant), do: :ok

  def compliance_tone(:read_only), do: :info

  def compliance_tone(:warn), do: :warn

  def compliance_tone(:violation), do: :danger

  def compliance_tone(_), do: :neutral

  def decode_json_map(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  def decode_json_map(_), do: %{}

  def decode_json_list(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> list
      _ -> []
    end
  end

  def decode_json_list(_), do: []

  def non_blank(val) when is_binary(val) do
    trimmed = String.trim(val)
    if trimmed == "", do: nil, else: trimmed
  end

  def non_blank(_), do: nil

  def parse_pos_int(val, _default) when is_integer(val) and val > 0, do: val

  def parse_pos_int(val, default) when is_binary(val) do
    case Integer.parse(String.trim(val)) do
      {n, ""} when n > 0 -> n
      _ -> default
    end
  end

  def parse_pos_int(_, default), do: default

  def format_publish_error(:read_only_review_run),
    do: "Run is in read-only PR review mode (publish disabled)."

  def format_publish_error(:no_candidate_commit),
    do: "No promoted candidate commit exists yet."

  def format_publish_error(:candidate_commit_mismatch),
    do: "Candidate commit changed since this view loaded."

  def format_publish_error(:verification_checks_not_valid),
    do: "Required verification checks are missing or invalidated for the active candidate commit."

  def format_publish_error(:critical_review_required),
    do:
      "Critical final review (Opus or explicit human sign-off) is required for this exact candidate."

  def format_publish_error({:local_branch_only, safety_decision}),
    do:
      "Remote push blocked (#{safety_decision.blocker_code}); deliver locally to #{safety_decision.local_branch}."

  def format_publish_error(other), do: format_reason(other)

  def safe_http_url?(url) when is_binary(url) do
    trimmed = String.trim(url)
    String.starts_with?(trimmed, "https://") or String.starts_with?(trimmed, "http://")
  end

  def safe_http_url?(_), do: false
end
