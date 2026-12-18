defmodule Beam.Approvals.Resources do
  @moduledoc false

  def maybe_put_resource(map, nil), do: map

  def maybe_put_resource(map, res), do: Map.put(map, :external_resource, res)

  def maybe_put_map(map, _key, nil), do: map

  def maybe_put_map(map, key, val), do: Map.put(map, key, val)

  def normalize_resource_map(map) when is_map(map), do: map

  def normalize_resource_map(json) when is_binary(json) do
    case Jason.decode(json) do
      {:ok, map} when is_map(map) -> map
      _ -> %{}
    end
  end

  def normalize_resource_map(_), do: %{}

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

  def fetch_any(map, key) when is_map(map) and is_atom(key) do
    case Map.fetch(map, key) do
      {:ok, val} when not is_nil(val) -> val
      _ -> Map.get(map, Atom.to_string(key))
    end
  end

  def fetch_any(_, _), do: nil

  def fetch_str(map, key) do
    case fetch_any(map, key) do
      s when is_binary(s) ->
        trimmed = String.trim(s)
        if trimmed == "", do: nil, else: trimmed

      _ ->
        nil
    end
  end

  def fetch_int(map, key) do
    case fetch_any(map, key) do
      n when is_integer(n) -> n
      _ -> nil
    end
  end

  def non_blank(s) when is_binary(s) do
    trimmed = String.trim(s)
    if trimmed == "", do: nil, else: trimmed
  end

  def non_blank(_), do: nil

  def format_drift_reason(atom) when is_atom(atom), do: Atom.to_string(atom)

  def format_drift_reason(other), do: inspect(other)
end
