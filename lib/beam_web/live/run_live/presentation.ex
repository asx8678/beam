defmodule BeamWeb.RunLive.Presentation do
  @moduledoc false

  @default_events_limit 50

  # ---------------------------------------------------------------------------
  # Mount & URL Params
  # ---------------------------------------------------------------------------
  use BeamWeb, :html

  def view_patch_path(run_id, view, nil), do: ~p"/runs/#{run_id}?view=#{view}"

  def view_patch_path(run_id, view, task_id),
    do: ~p"/runs/#{run_id}?view=#{view}&task=#{task_id}"

  def maybe_put_host_path(map, source_ref) when is_binary(source_ref) do
    trimmed = String.trim(source_ref)

    if trimmed != "" and not String.contains?(trimmed, "://") do
      Map.put(map, "host_path", trimmed)
    else
      map
    end
  end

  def maybe_put_host_path(map, _), do: map

  def decode_effort_mismatch(nil), do: nil

  def decode_effort_mismatch(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) and map != %{} -> map
      _ -> nil
    end
  end

  def decode_json_list(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, list} when is_list(list) -> list
      _ -> []
    end
  end

  def decode_json_list(_), do: []

  def decode_json_map(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  def decode_json_map(_), do: %{}

  def format_input_ref(ref) when is_binary(ref), do: ref

  def format_input_ref(ref) when is_map(ref) or is_list(ref) do
    Jason.encode!(ref)
  end

  def format_input_ref(other), do: to_string(other)

  def default_events_limit, do: @default_events_limit

  def visible_events(events, true), do: events

  def visible_events(events, false) do
    if length(events) > @default_events_limit do
      Enum.take(events, -@default_events_limit)
    else
      events
    end
  end

  def format_duration_sec(sec) when is_integer(sec) and sec > 0 do
    hours = div(sec, 3_600)
    mins = div(rem(sec, 3_600), 60)
    rem_sec = rem(sec, 60)

    cond do
      hours > 0 and mins > 0 -> "#{hours}h #{mins}m"
      hours > 0 -> "#{hours}h"
      mins > 0 and rem_sec > 0 -> "#{mins}m #{rem_sec}s"
      mins > 0 -> "#{mins}m"
      true -> "#{rem_sec}s"
    end
  end

  def format_duration_sec(_), do: "n/a"

  def clean_backticks(str) when is_binary(str), do: String.replace(str, "`", "")

  def clean_backticks(other), do: other

  def safe_http_url?(url) when is_binary(url) do
    trimmed = String.trim(url)
    String.starts_with?(trimmed, "https://") or String.starts_with?(trimmed, "http://")
  end
end
