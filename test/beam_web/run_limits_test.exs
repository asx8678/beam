defmodule BeamWeb.RunLimitsTest do
  use ExUnit.Case, async: true
  alias BeamWeb.RunLimits

  test "invalid values never restore a paid default" do
    form = %{"credit_limit" => "10", "credit_stop_threshold_pct" => "90"}

    for invalid <- ["", "-2", "nan", "1.0000001", nil] do
      assert :error = RunLimits.parse(%{"credit_limit" => invalid}, form)
    end

    assert :error = RunLimits.parse(%{"credit_stop_threshold_pct" => "101"}, form)
    assert {:ok, 0, 9000} = RunLimits.parse(%{"credit_limit" => "0"}, form)
  end
end
