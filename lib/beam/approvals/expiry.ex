defmodule Beam.Approvals.Expiry do
  @moduledoc false
  alias Beam.Approvals.Resources
  alias Beam.Schemas.Validations
  @default_ttl_sec 300
  @min_ttl_sec 30
  @max_ttl_sec 900

  def stringify_map_keys(map) when is_map(map) do
    Map.new(map, fn {k, v} -> {to_string(k), v} end)
  end

  def stringify_map_keys(_), do: %{}

  def clamp_ttl(val) when is_integer(val), do: val |> max(@min_ttl_sec) |> min(@max_ttl_sec)

  def clamp_ttl(_), do: @default_ttl_sec

  def clamp_expires_at(%DateTime{} = dt, %DateTime{} = now_utc) do
    min_dt = DateTime.add(now_utc, @min_ttl_sec, :second)
    max_dt = DateTime.add(now_utc, @max_ttl_sec, :second)

    cond do
      DateTime.compare(dt, min_dt) == :lt -> min_dt
      DateTime.compare(dt, max_dt) == :gt -> max_dt
      true -> dt
    end
  end

  def resolve_expires_at(attrs, now_utc, ttl_sec) do
    raw_dt =
      case Resources.fetch_any(attrs, :expires_at) do
        %DateTime{} = dt ->
          dt

        iso when is_binary(iso) ->
          case Validations.parse_utc_datetime(iso) do
            {:ok, %DateTime{} = dt} -> dt
            _ -> DateTime.add(now_utc, ttl_sec, :second)
          end

        _ ->
          DateTime.add(now_utc, ttl_sec, :second)
      end

    raw_dt
    |> clamp_expires_at(now_utc)
    |> normalize_usec()
  end

  def normalize_usec(%DateTime{} = dt) do
    {usec, _} = dt.microsecond
    %{dt | microsecond: {usec, 6}}
  end
end
