defmodule BeamWeb.EventSummary do
  @moduledoc false
  alias Beam.Redactor

  def format_event_payload_summary(json) when is_binary(json) and json != "" do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) and map != %{} ->
        preferred_keys = [
          "status",
          "mode",
          "risk_category",
          "decision_kind",
          "check_name",
          "task_id",
          "reason",
          "note",
          "step",
          "plan_revision"
        ]

        keys =
          (preferred_keys ++ Map.keys(map))
          |> Enum.uniq()
          |> Enum.filter(&Map.has_key?(map, &1))
          |> Enum.take(3)

        keys
        |> Enum.map(fn k ->
          val = map[k]
          formatted_val = format_payload_val(val)
          "#{k}=#{formatted_val}"
        end)
        |> Enum.join(" · ")
        |> Redactor.redact()
        |> truncate_summary(120)

      _ ->
        ""
    end
  end

  def format_event_payload_summary(_), do: ""

  defp format_payload_val(v) when is_binary(v), do: truncate_summary(v, 48)
  defp format_payload_val(v) when is_number(v) or is_boolean(v), do: to_string(v)
  defp format_payload_val(nil), do: "null"

  defp format_payload_val(v) when is_map(v) or is_list(v) do
    v |> Jason.encode!() |> truncate_summary(48)
  end

  defp format_payload_val(v), do: to_string(v)

  defp truncate_summary(str, max_len) when is_binary(str) do
    if String.length(str) > max_len do
      String.slice(str, 0, max_len - 1) <> "…"
    else
      str
    end
  end
end
