defmodule BeamWeb.HistoryLive.Filters do
  @moduledoc false

  use BeamWeb, :html

  def default_filters do
    %{"project_id" => "", "query" => "", "risk_category" => "", "status" => ""}
  end

  def parse_filters_from_params(params) when is_map(params) do
    %{
      "project_id" => String.trim(to_string(params["project_id"] || "")),
      "query" => String.trim(to_string(params["query"] || "")),
      "risk_category" => String.trim(to_string(params["risk"] || params["risk_category"] || "")),
      "status" => String.trim(to_string(params["status"] || ""))
    }
  end

  def parse_filters_from_params(_), do: default_filters()

  def parse_page_param(val) when is_integer(val) and val > 0, do: val

  def parse_page_param(val) when is_binary(val) do
    case Integer.parse(String.trim(val)) do
      {n, ""} when n > 0 -> n
      _ -> 1
    end
  end

  def parse_page_param(_), do: 1

  def history_index_path(filters, page) do
    query_params =
      []
      |> maybe_put_query_param("project_id", filters["project_id"])
      |> maybe_put_query_param("query", filters["query"])
      |> maybe_put_query_param("risk", filters["risk_category"])
      |> maybe_put_query_param("status", filters["status"])
      |> maybe_put_page_param(page)

    case query_params do
      [] -> ~p"/history"
      pairs -> "/history?" <> URI.encode_query(pairs)
    end
  end

  defp maybe_put_query_param(list, _key, nil), do: list

  defp maybe_put_query_param(list, key, val) when is_binary(val) do
    trimmed = String.trim(val)
    if trimmed == "", do: list, else: list ++ [{key, trimmed}]
  end

  defp maybe_put_query_param(list, _key, _val), do: list

  defp maybe_put_page_param(list, page) when is_integer(page) and page > 1,
    do: list ++ [{"page", Integer.to_string(page)}]

  defp maybe_put_page_param(list, _page), do: list

  def filters_active?(filters) do
    Enum.any?(Map.values(filters), &(is_binary(&1) and String.trim(&1) != ""))
  end

  def run_status_tone("completed"), do: :ok

  def run_status_tone("running"), do: :info

  def run_status_tone("planning"), do: :info

  def run_status_tone("awaiting_review"), do: :warn

  def run_status_tone("paused"), do: :warn

  def run_status_tone("blocked"), do: :danger

  def run_status_tone("failed"), do: :danger

  def run_status_tone("cancelled"), do: :neutral

  def run_status_tone(_), do: :neutral

  def risk_tone("critical"), do: :danger

  def risk_tone("complex"), do: :warn

  def risk_tone(_), do: :neutral

  def decision_tone("approved_consumed"), do: :ok

  def decision_tone("pending"), do: :warn

  def decision_tone("denied"), do: :warn

  def decision_tone("blocked_no_override"), do: :danger

  def decision_tone("expired"), do: :danger

  def decision_tone("invalidated"), do: :danger

  def decision_tone(_), do: :neutral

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

  def maybe_put_non_blank(map, _key, nil), do: map

  def maybe_put_non_blank(map, _key, ""), do: map

  def maybe_put_non_blank(map, key, val), do: Map.put(map, key, val)
end
