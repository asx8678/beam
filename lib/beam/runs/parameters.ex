defmodule Beam.Runs.Parameters do
  @moduledoc false

  def fetch_val(map, key) when is_atom(key) do
    case Map.fetch(map, key) do
      {:ok, val} -> val
      :error -> Map.get(map, Atom.to_string(key))
    end
  end

  def fetch_str(map, key, default) do
    case fetch_val(map, key) do
      s when is_binary(s) -> s
      a when is_atom(a) and not is_nil(a) -> Atom.to_string(a)
      _ -> default
    end
  end

  def fetch_list(map, key) do
    case fetch_val(map, key) do
      list when is_list(list) -> list
      _ -> []
    end
  end

  def fetch_bool(map, key), do: fetch_val(map, key) in [true, 1, "true"]

  def fetch_pos_int(map, key, default) do
    case fetch_val(map, key) do
      n when is_integer(n) and n > 0 -> n
      _ -> default
    end
  end

  def fetch_non_neg_int(map, key, default) do
    case fetch_val(map, key) do
      n when is_integer(n) and n >= 0 -> n
      _ -> default
    end
  end

  def fetch_int_in_range(map, key, default, lo, hi) do
    case fetch_val(map, key) do
      n when is_integer(n) and n >= lo and n <= hi -> n
      _ -> default
    end
  end

  def maybe_put_kw(kw, _k, nil), do: kw

  def maybe_put_kw(kw, k, v), do: Keyword.put(kw, k, v)
end
