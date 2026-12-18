defmodule BeamWeb.RunLimits do
  @moduledoc "Validate the submitted units before deriving integer spend limits."
  def parse(input, form) do
    with {:ok, credits} <- amount(input, form, "credit_limit", "credit_limit_micros", 6),
         {:ok, threshold} <-
           amount(input, form, "credit_stop_threshold_pct", "credit_stop_threshold_bps", 2),
         true <- threshold in 1000..10000 do
      {:ok, credits, threshold}
    else
      _ -> :error
    end
  end

  defp amount(input, form, human, raw, scale) do
    cond do
      Map.has_key?(input, human) -> decimal(input[human], scale)
      Map.has_key?(input, raw) -> decimal(input[raw], 0)
      true -> decimal(form[human], scale)
    end
  end

  defp decimal(n, scale) when is_integer(n), do: decimal(Integer.to_string(n), scale)

  defp decimal(s, scale) when is_binary(s) and byte_size(s) <= 26 do
    with true <- Regex.match?(~r/\A(?:[0-9]+|[0-9]*\.[0-9]+)\z/, s),
         [whole, fraction] <- String.split(s <> ".", ".") |> Enum.take(2),
         true <- byte_size(fraction) <= scale,
         n = String.to_integer("0" <> whole <> String.pad_trailing(fraction, scale, "0")),
         true <- n <= 9_223_372_036_854_775_807 do
      {:ok, n}
    else
      _ -> :error
    end
  end

  defp decimal(_, _), do: :error
end
